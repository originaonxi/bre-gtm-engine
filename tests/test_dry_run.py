"""Integration test — full dry-run pipeline with synthetic data."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest.mark.asyncio
async def test_full_dry_run_pipeline(db_pool):
    """Run the full pipeline with synthetic data and verify outputs."""
    run_id = uuid4()

    # Step 1: Load synthetic signals
    fixtures = json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic_signals.json").read_text()
    )
    assert len(fixtures) == 5

    # Step 2: Insert signals
    from pipeline import SignalRecord, upsert_signals

    signals = [
        SignalRecord(
            country=f["country"], source=f["source"], signal_type=f["signal_type"],
            company_name=f["company_name"], project_name=f.get("project_name"),
            project_size_sqm=f.get("project_size_sqm"), location=f.get("location"),
            postcode=f.get("postcode"), state=f.get("state"),
            contact_name=f.get("contact_name"), contact_title=f.get("contact_title"),
            raw_data=f["raw_data"], run_id=run_id,
        )
        for f in fixtures
    ]
    count = await upsert_signals(db_pool, signals)
    assert count == 5

    # Step 3: Score (Pass 1)
    from pipeline.scorer import score_pre_enrichment, load_scoring_weights

    weights = await load_scoring_weights(db_pool)
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM signals WHERE processed = FALSE")
        for row in rows:
            raw = row["raw_data"] if isinstance(row["raw_data"], dict) else json.loads(row["raw_data"])
            score = score_pre_enrichment({"source": row["source"], "raw_data": raw}, weights)
            await conn.execute(
                "UPDATE signals SET pre_enrichment_score = $1, processed = TRUE WHERE id = $2",
                score, row["id"],
            )

    # Verify scoring
    async with db_pool.acquire() as conn:
        scored = await conn.fetch("SELECT * FROM signals WHERE processed = TRUE")
        assert len(scored) == 5
        for s in scored:
            assert s["pre_enrichment_score"] is not None
            assert 0 <= s["pre_enrichment_score"] <= 80

    # Step 4: Enrich (dry-run mock)
    from pipeline.enrichment import run_enrichment
    enriched_count = await run_enrichment(db_pool, run_id, dry_run=True)
    assert enriched_count > 0

    # Step 5: Post-score + persona match
    from pipeline.scorer import score_post_enrichment, compute_tier
    from pipeline.persona_matcher import match_persona

    async with db_pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.pre_enrichment_score, s.raw_data as srd,
                      s.source as ss, s.country as sc
               FROM leads l JOIN signals s ON l.signal_id = s.id
               WHERE l.intent_score IS NULL"""
        )
        for lead in leads:
            lead_dict = {
                "contact_email": lead["contact_email"],
                "contact_linkedin": lead["contact_linkedin"],
                "contact_title": lead["contact_title"],
            }
            final = score_post_enrichment(lead["pre_enrichment_score"] or 0, lead_dict, weights)
            tier = compute_tier(final)

            raw = lead["srd"] if isinstance(lead["srd"], dict) else json.loads(lead["srd"])
            persona = match_persona(
                {"source": lead["ss"], "country": lead["sc"], "raw_data": raw},
                lead_dict,
            )

            await conn.execute(
                """UPDATE leads SET intent_score=$1, tier=$2, persona_id=$3,
                   persona_confidence=$4, bre_product_fit=$5 WHERE id=$6""",
                final, tier, persona["persona_id"], persona["confidence"],
                persona["product_fit"], lead["id"],
            )

    # Verify leads have scores and personas
    async with db_pool.acquire() as conn:
        leads = await conn.fetch("SELECT * FROM leads WHERE intent_score IS NOT NULL")
        assert len(leads) > 0
        for lead in leads:
            assert lead["tier"] in (1, 2, 3, 4)
            assert lead["persona_id"] in range(1, 8)
            assert lead["intent_score"] >= 0
