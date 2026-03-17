"""BRE GTM Engine — Master CLI Orchestrator.

Usage:
    python3 agent.py --run full              # All stages sequentially
    python3 agent.py --run uk                # UK signals only
    python3 agent.py --run usa               # USA signals only
    python3 agent.py --run enrich            # Enrich signals with pre_enrichment_score >40
    python3 agent.py --run score             # Score unprocessed signals
    python3 agent.py --run outreach          # Generate outreach for enriched leads
    python3 agent.py --run deliver           # Build delivery queue independently
    python3 agent.py --run report            # Performance report
    python3 agent.py --run retention         # Check GDPR data retention (flag leads >24 months)
    python3 agent.py --dry-run               # Synthetic pipeline, no API calls
    python3 agent.py --country UK --tier 1   # Filter by country and tier
    python3 agent.py --suppress email --reason opt_out
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from uuid import uuid4

from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.layout import Layout
from dotenv import load_dotenv

load_dotenv()

console = Console()


async def run_signals_uk(pool, run_id, dry_run: bool = False) -> int:
    """Ingest UK signals."""
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="UK")

    from pipeline.signals_uk import fetch_all_uk
    from pipeline import upsert_signals
    signals = await fetch_all_uk(run_id)
    count = await upsert_signals(pool, signals)
    return count


async def run_signals_usa(pool, run_id, dry_run: bool = False) -> int:
    """Ingest USA signals."""
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="USA")

    from pipeline.signals_usa import fetch_all_usa
    from pipeline import upsert_signals
    signals = await fetch_all_usa(run_id)
    count = await upsert_signals(pool, signals)
    return count


async def run_scoring(pool, run_id) -> int:
    """Score all unprocessed signals (Pass 1)."""
    from pipeline.scorer import score_pre_enrichment, load_scoring_weights

    weights = await load_scoring_weights(pool)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM signals WHERE processed = FALSE"
        )

    count = 0
    async with pool.acquire() as conn:
        for row in rows:
            signal = {
                "source": row["source"],
                "raw_data": row["raw_data"] if isinstance(row["raw_data"], dict) else json.loads(row["raw_data"]),
            }
            score = score_pre_enrichment(signal, weights)

            await conn.execute(
                """UPDATE signals
                   SET pre_enrichment_score = $1, processed = TRUE, run_id = $2
                   WHERE id = $3""",
                score, run_id, row["id"],
            )
            count += 1

    return count


async def run_post_scoring(pool, run_id) -> int:
    """Score Pass 2 — add Dimension 4 after enrichment."""
    from pipeline.scorer import score_post_enrichment, compute_tier, load_scoring_weights
    from pipeline.persona_matcher import match_persona

    weights = await load_scoring_weights(pool)

    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.pre_enrichment_score, s.raw_data as signal_raw_data,
                      s.source as signal_source, s.country as signal_country
               FROM leads l
               JOIN signals s ON l.signal_id = s.id
               WHERE l.intent_score IS NULL"""
        )

    count = 0
    async with pool.acquire() as conn:
        for lead in leads:
            lead_dict = {
                "contact_email": lead["contact_email"],
                "contact_linkedin": lead["contact_linkedin"],
                "contact_title": lead["contact_title"],
            }
            pre_score = lead["pre_enrichment_score"] or 0
            final_score = score_post_enrichment(pre_score, lead_dict, weights)
            tier = compute_tier(final_score)

            # Persona matching
            raw_data = lead["signal_raw_data"]
            if isinstance(raw_data, str):
                raw_data = json.loads(raw_data)
            signal_for_persona = {
                "source": lead["signal_source"],
                "country": lead["signal_country"],
                "raw_data": raw_data,
            }
            persona_result = match_persona(signal_for_persona, lead_dict)

            await conn.execute(
                """UPDATE leads
                   SET intent_score = $1, tier = $2,
                       persona_id = $3, persona_confidence = $4,
                       bre_product_fit = $5, run_id = $6
                   WHERE id = $7""",
                final_score, tier,
                persona_result["persona_id"],
                persona_result["confidence"],
                persona_result["product_fit"],
                run_id, lead["id"],
            )

            # Also update the signal's intent_score
            await conn.execute(
                "UPDATE signals SET intent_score = $1 WHERE id = $2",
                final_score, lead["signal_id"],
            )

            count += 1

    return count


async def run_enrichment(pool, run_id, dry_run: bool = False) -> int:
    """Enrich qualifying signals."""
    from pipeline.enrichment import run_enrichment as _run_enrichment
    return await _run_enrichment(pool, run_id, dry_run)


async def run_outreach(pool, run_id, dry_run: bool = False) -> int:
    """Generate outreach."""
    from pipeline.outreach_generator import run_outreach_generation
    return await run_outreach_generation(pool, run_id, dry_run)


async def run_delivery(pool, run_id) -> int:
    """Build delivery queue."""
    from pipeline.delivery import run_delivery_queue
    return await run_delivery_queue(pool, run_id)


async def run_report(pool) -> dict:
    """Generate performance report."""
    from pipeline.feedback_loop import run_feedback_loop
    report = await run_feedback_loop(pool)

    report_path = Path("results") / f"performance_report_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))

    return report


async def run_daily_report(pool) -> dict:
    """Generate daily pipeline report."""
    from pipeline.delivery import generate_daily_report

    report = await generate_daily_report(pool)

    report_path = Path("results") / f"daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))

    return report


async def _load_synthetic_signals(pool, run_id, country: Optional[str] = None) -> int:
    """Load synthetic fixtures into DB for dry-run."""
    fixtures_path = Path("tests/fixtures/synthetic_signals.json")
    fixtures = json.loads(fixtures_path.read_text())

    if country:
        fixtures = [f for f in fixtures if f["country"] == country]

    from pipeline import SignalRecord, upsert_signals

    signals = [
        SignalRecord(
            country=f["country"],
            source=f["source"],
            signal_type=f["signal_type"],
            company_name=f["company_name"],
            project_name=f.get("project_name"),
            project_size_sqm=f.get("project_size_sqm"),
            location=f.get("location"),
            postcode=f.get("postcode"),
            state=f.get("state"),
            contact_name=f.get("contact_name"),
            contact_title=f.get("contact_title"),
            raw_data=f["raw_data"],
            run_id=run_id,
        )
        for f in fixtures
    ]

    return await upsert_signals(pool, signals)


async def suppress_email(pool, email: str, reason: str) -> None:
    """Add email to suppression list."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO suppression_list (email, reason, added_by)
               VALUES ($1, $2, 'cli')
               ON CONFLICT (email) DO NOTHING""",
            email, reason,
        )
    console.print(f"[green]Suppressed {email} (reason: {reason})[/green]")


def build_dashboard(stats: dict) -> Panel:
    """Build Rich dashboard panel from pipeline stats."""
    layout = Layout()

    # Signals table
    signals_table = Table(title="Signals", show_header=True)
    signals_table.add_column("Source", style="cyan")
    signals_table.add_column("UK", justify="right")
    signals_table.add_column("USA", justify="right")

    uk = stats.get("signals_uk", {})
    usa = stats.get("signals_usa", {})
    for source in ["planning", "companies_house", "contracts", "green_finance", "linkedin",
                    "permits", "sec_edgar", "leed"]:
        uk_count = uk.get(source, 0)
        usa_count = usa.get(source, 0)
        if uk_count or usa_count:
            signals_table.add_row(source, str(uk_count), str(usa_count))

    signals_table.add_row("[bold]Total[/bold]",
                         f"[bold]{sum(uk.values())}[/bold]",
                         f"[bold]{sum(usa.values())}[/bold]")

    # Personas table
    persona_table = Table(title="Personas", show_header=True)
    persona_table.add_column("Persona", style="green")
    persona_table.add_column("UK", justify="right")
    persona_table.add_column("USA", justify="right")

    for p in stats.get("personas", []):
        persona_table.add_row(p["name"], str(p.get("uk", 0)), str(p.get("usa", 0)))

    # Summary
    tiers = stats.get("tiers", {})
    queue = stats.get("queue", {})
    top_lead = stats.get("top_lead", {})

    summary = (
        f"[bold]TIERS[/bold]  T1: {tiers.get(1, 0)} | T2: {tiers.get(2, 0)} | "
        f"T3: {tiers.get(3, 0)} | Monitor: {tiers.get(4, 0)}\n"
        f"[bold]QUEUE[/bold]  Email: {queue.get('email', 0)} | LinkedIn: {queue.get('linkedin', 0)}\n"
    )

    if top_lead:
        summary += (
            f"[bold]TOP LEAD[/bold]: {top_lead.get('company', 'N/A')} — "
            f"Score: {top_lead.get('score', 0)} | {top_lead.get('persona', 'N/A')}\n"
        )

    pipeline_value = stats.get("pipeline_value", 0)
    summary += f"[bold]PIPELINE VALUE[/bold]: ~\u00a3{pipeline_value:,.0f}"

    content = f"{signals_table}\n\n{persona_table}\n\n{summary}"

    return Panel(
        content,
        title=f"[bold blue]BRE GTM Engine — Pipeline Run {datetime.now().strftime('%Y-%m-%d %H:%M')}[/bold blue]",
        border_style="blue",
    )


async def collect_dashboard_stats(pool) -> dict:
    """Collect stats for the dashboard."""
    stats: dict = {"signals_uk": {}, "signals_usa": {}, "personas": [], "tiers": {}, "queue": {}}

    async with pool.acquire() as conn:
        # Signals by source and country
        rows = await conn.fetch(
            "SELECT country, source, COUNT(*) as cnt FROM signals GROUP BY country, source"
        )
        for r in rows:
            key = "signals_uk" if r["country"] == "UK" else "signals_usa"
            stats[key][r["source"]] = r["cnt"]

        # Personas by country
        rows = await conn.fetch(
            """SELECT p.name, l.country, COUNT(*) as cnt
               FROM leads l JOIN personas p ON l.persona_id = p.id
               GROUP BY p.name, l.country"""
        )
        persona_map: dict = {}
        for r in rows:
            name = r["name"]
            if name not in persona_map:
                persona_map[name] = {"name": name, "uk": 0, "usa": 0}
            if r["country"] == "UK":
                persona_map[name]["uk"] = r["cnt"]
            else:
                persona_map[name]["usa"] = r["cnt"]
        stats["personas"] = list(persona_map.values())

        # Tiers
        rows = await conn.fetch(
            "SELECT tier, COUNT(*) as cnt FROM leads WHERE tier IS NOT NULL GROUP BY tier"
        )
        stats["tiers"] = {r["tier"]: r["cnt"] for r in rows}

        # Queue
        rows = await conn.fetch(
            "SELECT channel, COUNT(*) as cnt FROM delivery_queue GROUP BY channel"
        )
        email_count = sum(r["cnt"] for r in rows if r["channel"] == "email")
        linkedin_count = sum(r["cnt"] for r in rows if "linkedin" in r["channel"])
        stats["queue"] = {"email": email_count, "linkedin": linkedin_count}

        # Top lead
        top = await conn.fetchrow(
            """SELECT l.company_name, l.intent_score, p.name as persona_name
               FROM leads l LEFT JOIN personas p ON l.persona_id = p.id
               ORDER BY l.intent_score DESC NULLS LAST LIMIT 1"""
        )
        if top:
            stats["top_lead"] = {
                "company": top["company_name"],
                "score": top["intent_score"],
                "persona": top["persona_name"],
            }

        # Pipeline value estimate
        lead_count = await conn.fetchval(
            "SELECT COUNT(*) FROM leads WHERE tier IN (1, 2, 3)"
        )
        stats["pipeline_value"] = (lead_count or 0) * 78000  # avg deal value

    return stats


async def main() -> None:
    parser = argparse.ArgumentParser(description="BRE GTM Engine")
    parser.add_argument("--run", choices=["full", "uk", "usa", "enrich", "score", "outreach", "deliver", "report", "retention"])
    parser.add_argument("--dry-run", action="store_true", help="Use synthetic data, no external APIs")
    parser.add_argument("--country", choices=["UK", "USA"])
    parser.add_argument("--tier", type=int, choices=[1, 2, 3, 4])
    parser.add_argument("--suppress", metavar="EMAIL", help="Add email to suppression list")
    parser.add_argument("--reason", choices=["existing_customer", "opt_out", "gdpr_deletion"],
                       default="opt_out")

    args = parser.parse_args()

    from database.connection import get_pool, close_pool
    pool = await get_pool()
    run_id = uuid4()

    try:
        if args.suppress:
            await suppress_email(pool, args.suppress, args.reason)
            return

        if not args.run and not args.dry_run:
            parser.print_help()
            return

        dry_run = args.dry_run
        run_mode = args.run or "full"

        console.print(f"\n[bold blue]BRE GTM Engine[/bold blue] — Run: {run_mode} | "
                      f"Dry-run: {dry_run} | Run ID: {run_id}\n")

        if run_mode == "full" or run_mode == "uk":
            console.print("[cyan]Ingesting UK signals...[/cyan]")
            count = await run_signals_uk(pool, run_id, dry_run)
            console.print(f"  UK signals: {count}")

        if run_mode == "full" or run_mode == "usa":
            console.print("[cyan]Ingesting USA signals...[/cyan]")
            count = await run_signals_usa(pool, run_id, dry_run)
            console.print(f"  USA signals: {count}")

        if run_mode in ("full", "score"):
            console.print("[cyan]Scoring signals (Pass 1)...[/cyan]")
            count = await run_scoring(pool, run_id)
            console.print(f"  Scored: {count}")

        if run_mode in ("full", "enrich"):
            console.print("[cyan]Enriching leads...[/cyan]")
            count = await run_enrichment(pool, run_id, dry_run)
            console.print(f"  Enriched: {count}")

        if run_mode in ("full",):
            console.print("[cyan]Scoring leads (Pass 2 + Persona matching)...[/cyan]")
            count = await run_post_scoring(pool, run_id)
            console.print(f"  Post-scored: {count}")

        if run_mode in ("full", "outreach"):
            console.print("[cyan]Generating outreach...[/cyan]")
            count = await run_outreach(pool, run_id, dry_run)
            console.print(f"  Outreach generated: {count}")

        if run_mode in ("full", "deliver"):
            console.print("[cyan]Building delivery queue...[/cyan]")
            count = await run_delivery(pool, run_id)
            console.print(f"  Queued: {count}")

        if run_mode in ("full",):
            report = await run_daily_report(pool)
            console.print(f"  Daily report: results/daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "report":
            report = await run_report(pool)
            console.print(f"  Report: results/performance_report_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "retention":
            from compliance.gdpr import check_retention
            async with pool.acquire() as conn:
                flagged = await check_retention(conn)
            console.print(f"  Flagged for retention: {len(flagged)} leads >24 months with no engagement")
            for lead in flagged[:10]:
                console.print(f"    - {lead['company_name']} ({lead['contact_email']})")

        # Show dashboard
        stats = await collect_dashboard_stats(pool)
        dashboard = build_dashboard(stats)
        console.print(dashboard)

    finally:
        await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
