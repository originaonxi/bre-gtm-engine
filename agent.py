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
    python3 agent.py --run retention         # Check GDPR data retention
    python3 agent.py --dry-run               # Synthetic pipeline, ZERO external deps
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
from typing import Any, Dict, List, Optional
from uuid import uuid4

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from dotenv import load_dotenv

load_dotenv()

console = Console()

# ─── Persona names for display (avoids DB query in dry-run) ───
PERSONA_NAMES = {
    1: "The Green Finance Borrower",
    2: "The Planning Permission Pursuer",
    3: "The ESG Report Builder",
    4: "The LEED Switcher",
    5: "The Asset Value Maximizer",
    6: "The Public Sector Complier",
    7: "The Industrial ESG Pioneer",
}


# ═══════════════════════════════════════════════════════════════
# DRY-RUN: Entirely in-memory, zero external dependencies
# ═══════════════════════════════════════════════════════════════

def _load_fixtures() -> List[dict]:
    """Load synthetic signal fixtures from JSON."""
    fixtures_path = Path(__file__).parent / "tests" / "fixtures" / "synthetic_signals.json"
    return json.loads(fixtures_path.read_text())


def _run_dry_run() -> None:
    """Run the full pipeline in-memory with synthetic data. No DB, no APIs."""
    from pipeline.scorer import (
        score_pre_enrichment, score_post_enrichment, compute_tier, DEFAULT_WEIGHTS,
    )
    from pipeline.persona_matcher import match_persona, PERSONAS

    run_id = uuid4()
    console.print(f"\n[bold blue]BRE GTM Engine[/bold blue] — [yellow]DRY-RUN[/yellow] | Run ID: {run_id}\n")
    console.print("[dim]No external dependencies required — running entirely in-memory.[/dim]\n")

    # ── Step 1: Load synthetic signals ──
    console.print("[cyan]Loading synthetic signals...[/cyan]")
    fixtures = _load_fixtures()
    console.print(f"  Loaded: {len(fixtures)} signals ({sum(1 for f in fixtures if f['country'] == 'UK')} UK, {sum(1 for f in fixtures if f['country'] == 'USA')} USA)")

    # ── Step 2: Score (Pass 1 — pre-enrichment) ──
    console.print("[cyan]Scoring signals (Pass 1 — pre-enrichment)...[/cyan]")
    signals = []
    for f in fixtures:
        signal = {
            "source": f["source"],
            "raw_data": f["raw_data"],
            "country": f["country"],
        }
        pre_score = score_pre_enrichment(signal, DEFAULT_WEIGHTS)
        signals.append({
            **f,
            "pre_enrichment_score": pre_score,
            "id": str(uuid4()),
        })
    console.print(f"  Scored: {len(signals)} signals")
    for s in signals:
        console.print(f"    {s['company_name']}: pre_enrichment_score={s['pre_enrichment_score']}")

    # ── Step 3: Mock enrichment ──
    console.print("[cyan]Enriching leads (mock)...[/cyan]")
    leads = []
    for s in signals:
        if s["pre_enrichment_score"] <= 40:
            console.print(f"    [dim]Skipping {s['company_name']} (score {s['pre_enrichment_score']} <= 40)[/dim]")
            continue

        lead = {
            "id": str(uuid4()),
            "signal_id": s["id"],
            "company_name": s["company_name"],
            "country": s["country"],
            "location": s.get("location", ""),
            "contact_name": s.get("contact_name") or f"Mock Contact at {s['company_name']}",
            "contact_title": s.get("contact_title") or "Sustainability Director",
            "contact_email": f"contact@{s['company_name'].lower().replace(' ', '').replace('.', '')}.com",
            "contact_linkedin": f"https://linkedin.com/in/mock-{s['company_name'].lower().replace(' ', '-')}",
            "contact_phone": None,
            "company_size": "100-500",
            "company_revenue_est": "£10M-£50M" if s["country"] == "UK" else "$10M-$50M",
            "breeam_status": "none",
            "leed_status": "certified" if s["source"] == "leed" else "none",
            "enrichment_score": 70,
            "raw_data": s["raw_data"],
            "signal_source": s["source"],
            "signal_country": s["country"],
            "pre_enrichment_score": s["pre_enrichment_score"],
            "project_name": s.get("project_name"),
            "project_size_sqm": s.get("project_size_sqm"),
        }
        leads.append(lead)
    console.print(f"  Enriched: {len(leads)} leads")

    # ── Step 4: Score (Pass 2) + Persona matching ──
    console.print("[cyan]Scoring leads (Pass 2 + Persona matching)...[/cyan]")
    for lead in leads:
        lead_dict = {
            "contact_email": lead["contact_email"],
            "contact_linkedin": lead["contact_linkedin"],
            "contact_title": lead["contact_title"],
        }
        final_score = score_post_enrichment(lead["pre_enrichment_score"], lead_dict, DEFAULT_WEIGHTS)
        tier = compute_tier(final_score)

        signal_for_persona = {
            "source": lead["signal_source"],
            "country": lead["signal_country"],
            "raw_data": lead["raw_data"],
        }
        persona_result = match_persona(signal_for_persona, lead_dict)

        lead["intent_score"] = final_score
        lead["tier"] = tier
        lead["persona_id"] = persona_result["persona_id"]
        lead["persona_name"] = PERSONA_NAMES.get(persona_result["persona_id"], "Unknown")
        lead["persona_confidence"] = persona_result["confidence"]
        lead["bre_product_fit"] = persona_result["product_fit"]

    console.print(f"  Post-scored: {len(leads)} leads")

    # ── Step 5: Generate mock outreach ──
    console.print("[cyan]Generating outreach (mock templates)...[/cyan]")
    outreach_records = []
    for lead in leads:
        trigger = lead["raw_data"].get("text", "")[:150]
        product = ", ".join(lead["bre_product_fit"])
        name = lead["contact_name"]
        company = lead["company_name"]
        project = lead.get("project_name") or "your upcoming project"

        outreach = {
            "lead_id": lead["id"],
            "persona_id": lead["persona_id"],
            "model_used": "template-dry-run",
            "email_subject": f"BREEAM for {project}"[:60],
            "email_touch_1": (
                f"Dear {name},\n\n"
                f"I noticed {company}'s recent activity — {trigger[:100]}. "
                f"At BRE Group, we help organisations like yours achieve BREEAM certification, "
                f"which delivers a 3-12% rental premium and is recognised by GRESB and UNPRI.\n\n"
                f"Would you have 15 minutes this week for a quick call?\n\n"
                f"Best regards,\nBRE Group Business Development"
            ),
            "email_touch_2": (
                f"Hi {name},\n\n"
                f"Following up on my previous note. BREEAM-certified buildings achieve "
                f"8-10% higher sale prices. With {product} we can help {company} "
                f"get started quickly.\n\nHappy to share a brief case study?\n\nBest,\nBRE Group"
            ),
            "email_touch_3": (
                f"Hi {name},\n\n"
                f"One final thought — with 600,000+ buildings certified globally and "
                f"90%+ growth in North America, BREEAM is accelerating. "
                f"I'd love to share how similar organisations have benefited.\n\n"
                f"15-minute call at your convenience?\n\nBRE Group"
            ),
            "linkedin_connect": (
                f"Hi {name}, I saw {company}'s work in sustainability. "
                f"BRE Group (BREEAM) helps organisations like yours. Would love to connect."
            )[:300],
            "linkedin_inmail": (
                f"Hi {name}, noticed {company}'s recent {lead['signal_source']} activity. "
                f"BREEAM certification could support your goals — 3-12% rental premium, "
                f"recognised by GRESB/UNPRI. Quick 15-min call?"
            )[:400],
        }
        outreach_records.append(outreach)
    console.print(f"  Outreach generated: {len(outreach_records)} messages")

    # ── Step 6: Build mock delivery queue ──
    console.print("[cyan]Building delivery queue...[/cyan]")
    queue_entries = []
    for lead, outreach in zip(leads, outreach_records):
        for channel in ["email", "linkedin_connect"]:
            queue_entries.append({
                "company": lead["company_name"],
                "contact": lead["contact_name"],
                "channel": channel,
                "priority": lead["tier"],
                "country": lead["country"],
            })
    console.print(f"  Queued: {len(queue_entries)} entries")

    # ── Step 7: Write daily report ──
    report = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "mode": "dry-run",
        "leads": [
            {
                "company": l["company_name"],
                "contact": l["contact_name"],
                "email": l["contact_email"],
                "score": l["intent_score"],
                "tier": l["tier"],
                "persona": l["persona_name"],
                "project": l.get("project_name"),
                "source": l["signal_source"],
                "country": l["country"],
            }
            for l in leads
        ],
        "outreach_count": len(outreach_records),
        "queue_count": len(queue_entries),
    }
    report_path = Path("results") / f"daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    console.print(f"  Daily report: {report_path}")

    # ── Step 8: Dashboard ──
    stats = _collect_dry_run_stats(fixtures, leads, queue_entries)
    dashboard = build_dashboard(stats)
    console.print(dashboard)

    # ── Step 9: Sample lead card ──
    if leads:
        best = max(leads, key=lambda l: l["intent_score"])
        _print_lead_card(best, outreach_records)

    console.print(f"\n[bold green]Dry-run complete.[/bold green] {len(leads)} leads processed, "
                  f"{len(outreach_records)} outreach messages generated.\n")


def _collect_dry_run_stats(fixtures: list, leads: list, queue: list) -> dict:
    """Collect dashboard stats from in-memory data."""
    stats: Dict[str, Any] = {"signals_uk": {}, "signals_usa": {}, "personas": [], "tiers": {}, "queue": {}}

    for f in fixtures:
        key = "signals_uk" if f["country"] == "UK" else "signals_usa"
        source = f["source"]
        stats[key][source] = stats[key].get(source, 0) + 1

    persona_map: Dict[str, Dict[str, Any]] = {}
    for l in leads:
        name = l["persona_name"]
        if name not in persona_map:
            persona_map[name] = {"name": name, "uk": 0, "usa": 0}
        if l["country"] == "UK":
            persona_map[name]["uk"] += 1
        else:
            persona_map[name]["usa"] += 1
    stats["personas"] = list(persona_map.values())

    for l in leads:
        tier = l["tier"]
        stats["tiers"][tier] = stats["tiers"].get(tier, 0) + 1

    email_count = sum(1 for q in queue if q["channel"] == "email")
    linkedin_count = sum(1 for q in queue if "linkedin" in q["channel"])
    stats["queue"] = {"email": email_count, "linkedin": linkedin_count}

    if leads:
        best = max(leads, key=lambda l: l["intent_score"])
        stats["top_lead"] = {
            "company": best["company_name"],
            "score": best["intent_score"],
            "persona": best["persona_name"],
        }

    actionable = sum(1 for l in leads if l["tier"] in (1, 2, 3))
    stats["pipeline_value"] = actionable * 78000

    return stats


def _print_lead_card(lead: dict, outreach_records: list) -> None:
    """Print a detailed sample lead card."""
    outreach = next((o for o in outreach_records if o["lead_id"] == lead["id"]), None)

    card = Table(title=f"Sample Lead Card — {lead['company_name']}", show_header=False,
                 title_style="bold magenta", border_style="magenta", padding=(0, 2))
    card.add_column("Field", style="bold cyan", width=22)
    card.add_column("Value")

    card.add_row("Company", lead["company_name"])
    card.add_row("Contact", f"{lead['contact_name']} ({lead['contact_title']})")
    card.add_row("Email", lead["contact_email"])
    card.add_row("LinkedIn", lead["contact_linkedin"])
    card.add_row("Location", lead.get("location", "N/A"))
    card.add_row("Country", lead["country"])
    card.add_row("Project", lead.get("project_name") or "N/A")
    card.add_row("Project Size", f"{lead.get('project_size_sqm', 'N/A')} sqm" if lead.get("project_size_sqm") else "N/A")
    card.add_row("Signal Source", lead["signal_source"])
    card.add_row("Intent Score", f"[bold]{lead['intent_score']}[/bold] / 100")
    card.add_row("Tier", f"[bold]Tier {lead['tier']}[/bold]")
    card.add_row("Persona", lead["persona_name"])
    card.add_row("Confidence", f"{lead['persona_confidence']:.1%}")
    card.add_row("Product Fit", ", ".join(lead["bre_product_fit"]))
    card.add_row("BREEAM Status", lead["breeam_status"])
    card.add_row("LEED Status", lead["leed_status"])
    card.add_row("Company Size", lead["company_size"])
    card.add_row("Revenue Est.", lead["company_revenue_est"])
    card.add_row("Enrichment Score", str(lead["enrichment_score"]))

    if outreach:
        card.add_row("", "")
        card.add_row("[bold]Email Subject[/bold]", outreach["email_subject"])
        card.add_row("[bold]Touch 1[/bold]", outreach["email_touch_1"][:200] + "...")
        card.add_row("[bold]LinkedIn[/bold]", outreach["linkedin_connect"])

    console.print()
    console.print(card)


# ═══════════════════════════════════════════════════════════════
# PRODUCTION: Uses PostgreSQL + real APIs
# ═══════════════════════════════════════════════════════════════

async def run_signals_uk(pool, run_id, dry_run: bool = False) -> int:
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="UK")
    from pipeline.signals_uk import fetch_all_uk
    from pipeline import upsert_signals
    signals = await fetch_all_uk(run_id)
    return await upsert_signals(pool, signals)


async def run_signals_usa(pool, run_id, dry_run: bool = False) -> int:
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="USA")
    from pipeline.signals_usa import fetch_all_usa
    from pipeline import upsert_signals
    signals = await fetch_all_usa(run_id)
    return await upsert_signals(pool, signals)


async def run_scoring(pool, run_id) -> int:
    from pipeline.scorer import score_pre_enrichment, load_scoring_weights
    weights = await load_scoring_weights(pool)
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM signals WHERE processed = FALSE")
    count = 0
    async with pool.acquire() as conn:
        for row in rows:
            signal = {
                "source": row["source"],
                "raw_data": row["raw_data"] if isinstance(row["raw_data"], dict) else json.loads(row["raw_data"]),
            }
            score = score_pre_enrichment(signal, weights)
            await conn.execute(
                "UPDATE signals SET pre_enrichment_score = $1, processed = TRUE, run_id = $2 WHERE id = $3",
                score, run_id, row["id"],
            )
            count += 1
    return count


async def run_post_scoring(pool, run_id) -> int:
    from pipeline.scorer import score_post_enrichment, compute_tier, load_scoring_weights
    from pipeline.persona_matcher import match_persona
    weights = await load_scoring_weights(pool)
    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.pre_enrichment_score, s.raw_data as signal_raw_data,
                      s.source as signal_source, s.country as signal_country
               FROM leads l JOIN signals s ON l.signal_id = s.id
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
            raw_data = lead["signal_raw_data"]
            if isinstance(raw_data, str):
                raw_data = json.loads(raw_data)
            persona_result = match_persona(
                {"source": lead["signal_source"], "country": lead["signal_country"], "raw_data": raw_data},
                lead_dict,
            )
            await conn.execute(
                """UPDATE leads SET intent_score=$1, tier=$2, persona_id=$3,
                   persona_confidence=$4, bre_product_fit=$5, run_id=$6 WHERE id=$7""",
                final_score, tier, persona_result["persona_id"],
                persona_result["confidence"], persona_result["product_fit"],
                run_id, lead["id"],
            )
            await conn.execute(
                "UPDATE signals SET intent_score = $1 WHERE id = $2",
                final_score, lead["signal_id"],
            )
            count += 1
    return count


async def run_enrichment(pool, run_id, dry_run: bool = False) -> int:
    from pipeline.enrichment import run_enrichment as _run_enrichment
    return await _run_enrichment(pool, run_id, dry_run)


async def run_outreach(pool, run_id, dry_run: bool = False) -> int:
    from pipeline.outreach_generator import run_outreach_generation
    return await run_outreach_generation(pool, run_id, dry_run)


async def run_delivery(pool, run_id) -> int:
    from pipeline.delivery import run_delivery_queue
    return await run_delivery_queue(pool, run_id)


async def run_report(pool) -> dict:
    from pipeline.feedback_loop import run_feedback_loop
    report = await run_feedback_loop(pool)
    report_path = Path("results") / f"performance_report_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    return report


async def run_daily_report(pool) -> dict:
    from pipeline.delivery import generate_daily_report
    report = await generate_daily_report(pool)
    report_path = Path("results") / f"daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    return report


async def _load_synthetic_signals(pool, run_id, country: Optional[str] = None) -> int:
    fixtures_path = Path("tests/fixtures/synthetic_signals.json")
    fixtures = json.loads(fixtures_path.read_text())
    if country:
        fixtures = [f for f in fixtures if f["country"] == country]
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
    return await upsert_signals(pool, signals)


async def suppress_email(pool, email: str, reason: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO suppression_list (email, reason, added_by) VALUES ($1, $2, 'cli') ON CONFLICT (email) DO NOTHING",
            email, reason,
        )
    console.print(f"[green]Suppressed {email} (reason: {reason})[/green]")


def build_dashboard(stats: dict) -> Panel:
    """Build Rich dashboard panel from pipeline stats."""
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

    persona_table = Table(title="Personas", show_header=True)
    persona_table.add_column("Persona", style="green")
    persona_table.add_column("UK", justify="right")
    persona_table.add_column("USA", justify="right")
    for p in stats.get("personas", []):
        persona_table.add_row(p["name"], str(p.get("uk", 0)), str(p.get("usa", 0)))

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
    """Collect stats from PostgreSQL for the dashboard."""
    stats: dict = {"signals_uk": {}, "signals_usa": {}, "personas": [], "tiers": {}, "queue": {}}
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT country, source, COUNT(*) as cnt FROM signals GROUP BY country, source")
        for r in rows:
            key = "signals_uk" if r["country"] == "UK" else "signals_usa"
            stats[key][r["source"]] = r["cnt"]

        rows = await conn.fetch(
            "SELECT p.name, l.country, COUNT(*) as cnt FROM leads l JOIN personas p ON l.persona_id = p.id GROUP BY p.name, l.country"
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

        rows = await conn.fetch("SELECT tier, COUNT(*) as cnt FROM leads WHERE tier IS NOT NULL GROUP BY tier")
        stats["tiers"] = {r["tier"]: r["cnt"] for r in rows}

        rows = await conn.fetch("SELECT channel, COUNT(*) as cnt FROM delivery_queue GROUP BY channel")
        stats["queue"] = {
            "email": sum(r["cnt"] for r in rows if r["channel"] == "email"),
            "linkedin": sum(r["cnt"] for r in rows if "linkedin" in r["channel"]),
        }

        top = await conn.fetchrow(
            "SELECT l.company_name, l.intent_score, p.name as persona_name FROM leads l LEFT JOIN personas p ON l.persona_id = p.id ORDER BY l.intent_score DESC NULLS LAST LIMIT 1"
        )
        if top:
            stats["top_lead"] = {"company": top["company_name"], "score": top["intent_score"], "persona": top["persona_name"]}

        lead_count = await conn.fetchval("SELECT COUNT(*) FROM leads WHERE tier IN (1, 2, 3)")
        stats["pipeline_value"] = (lead_count or 0) * 78000
    return stats


# ═══════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════

async def main() -> None:
    parser = argparse.ArgumentParser(description="BRE GTM Engine")
    parser.add_argument("--run", choices=["full", "uk", "usa", "enrich", "score", "outreach", "deliver", "report", "retention"])
    parser.add_argument("--dry-run", action="store_true", help="Use synthetic data, ZERO external deps")
    parser.add_argument("--country", choices=["UK", "USA"])
    parser.add_argument("--tier", type=int, choices=[1, 2, 3, 4])
    parser.add_argument("--suppress", metavar="EMAIL", help="Add email to suppression list")
    parser.add_argument("--reason", choices=["existing_customer", "opt_out", "gdpr_deletion"], default="opt_out")

    args = parser.parse_args()

    # ── DRY-RUN: completely in-memory, no DB ──
    if args.dry_run:
        _run_dry_run()
        return

    # ── PRODUCTION: needs PostgreSQL ──
    if not args.run and not args.suppress:
        parser.print_help()
        return

    from database.connection import get_pool, close_pool
    pool = await get_pool()
    run_id = uuid4()

    try:
        if args.suppress:
            await suppress_email(pool, args.suppress, args.reason)
            return

        run_mode = args.run or "full"
        dry_run = False

        console.print(f"\n[bold blue]BRE GTM Engine[/bold blue] — Run: {run_mode} | Run ID: {run_id}\n")

        if run_mode in ("full", "uk"):
            console.print("[cyan]Ingesting UK signals...[/cyan]")
            count = await run_signals_uk(pool, run_id, dry_run)
            console.print(f"  UK signals: {count}")

        if run_mode in ("full", "usa"):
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

        if run_mode == "full":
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

        if run_mode == "full":
            await run_daily_report(pool)
            console.print(f"  Daily report: results/daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "report":
            await run_report(pool)
            console.print(f"  Report: results/performance_report_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "retention":
            from compliance.gdpr import check_retention
            async with pool.acquire() as conn:
                flagged = await check_retention(conn)
            console.print(f"  Flagged for retention: {len(flagged)} leads >24 months with no engagement")
            for lead in flagged[:10]:
                console.print(f"    - {lead['company_name']} ({lead['contact_email']})")

        stats = await collect_dashboard_stats(pool)
        dashboard = build_dashboard(stats)
        console.print(dashboard)

    finally:
        await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
