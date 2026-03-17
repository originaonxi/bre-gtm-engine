"""Delivery queue builder — formats outreach for manual send.

Handles timezone resolution, suppression checks, compliance footers,
and multi-touch scheduling.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID

from compliance.gdpr import privacy_notice_footer
from compliance.canspam import validate_email, opt_out_footer

# US state -> timezone mapping
US_TIMEZONE_MAP = {
    # Eastern
    "CT": "America/New_York", "DC": "America/New_York", "DE": "America/New_York",
    "FL": "America/New_York", "GA": "America/New_York", "IN": "America/New_York",
    "MA": "America/New_York", "MD": "America/New_York", "ME": "America/New_York",
    "MI": "America/New_York", "NC": "America/New_York", "NH": "America/New_York",
    "NJ": "America/New_York", "NY": "America/New_York", "OH": "America/New_York",
    "PA": "America/New_York", "RI": "America/New_York", "SC": "America/New_York",
    "VA": "America/New_York", "VT": "America/New_York", "WV": "America/New_York",
    # Central
    "AL": "America/Chicago", "AR": "America/Chicago", "IA": "America/Chicago",
    "IL": "America/Chicago", "KS": "America/Chicago", "KY": "America/Chicago",
    "LA": "America/Chicago", "MN": "America/Chicago", "MO": "America/Chicago",
    "MS": "America/Chicago", "ND": "America/Chicago", "NE": "America/Chicago",
    "OK": "America/Chicago", "SD": "America/Chicago", "TN": "America/Chicago",
    "TX": "America/Chicago", "WI": "America/Chicago",
    # Mountain
    "AZ": "America/Phoenix", "CO": "America/Denver", "ID": "America/Boise",
    "MT": "America/Denver", "NM": "America/Denver", "UT": "America/Denver",
    "WY": "America/Denver",
    # Pacific
    "CA": "America/Los_Angeles", "NV": "America/Los_Angeles",
    "OR": "America/Los_Angeles", "WA": "America/Los_Angeles",
    # Other
    "AK": "America/Anchorage", "HI": "Pacific/Honolulu",
}


def resolve_timezone(country: str, state: Optional[str] = None) -> str:
    """Resolve timezone from country and state."""
    if country == "UK":
        return "Europe/London"
    if state and state.upper() in US_TIMEZONE_MAP:
        return US_TIMEZONE_MAP[state.upper()]
    return "America/New_York"  # Default to Eastern for USA


async def should_suppress(
    conn,
    email: Optional[str],
    company_name: Optional[str],
) -> bool:
    """Check if a lead should be suppressed."""
    if email:
        row = await conn.fetchrow(
            "SELECT id FROM suppression_list WHERE email = $1", email
        )
        if row:
            return True

    if company_name:
        row = await conn.fetchrow(
            "SELECT id FROM suppression_list WHERE company_name = $1", company_name
        )
        if row:
            return True

    return False


def build_delivery_entries(
    outreach: Dict[str, Any],
    lead: Dict[str, Any],
    timezone_str: str,
) -> List[Dict[str, Any]]:
    """Build delivery queue entries from outreach record."""
    entries: List[Dict[str, Any]] = []
    now = datetime.now(timezone.utc)
    tier = lead.get("tier", 4)
    country = lead.get("country", "UK")
    compliance_basis = "legitimate_interest" if country == "UK" else "consent"

    # Append compliance footer to email messages
    if country == "UK":
        footer = "\n\n" + privacy_notice_footer()
    else:
        physical_address = os.environ.get(
            "CANSPAM_PHYSICAL_ADDRESS",
            "BRE Group, Bucknalls Lane, Watford, WD25 9XX, UK",
        )
        footer = "\n\n" + opt_out_footer("https://bregroup.com/unsubscribe")
        footer += f"\n{physical_address}"

    # Email touch 1 — immediate
    if outreach.get("email_touch_1"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_1"] + footer,
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # Email touch 2 — day 5
    if outreach.get("email_touch_2"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_2"] + footer,
            "scheduled_at": now + timedelta(days=5),
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # Email touch 3 — day 14
    if outreach.get("email_touch_3"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_3"] + footer,
            "scheduled_at": now + timedelta(days=14),
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # LinkedIn connect — immediate
    if outreach.get("linkedin_connect"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "linkedin_connect",
            "subject": None,
            "message": outreach["linkedin_connect"],
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # LinkedIn InMail — immediate (for premium contacts)
    if outreach.get("linkedin_inmail"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "linkedin_inmail",
            "subject": None,
            "message": outreach["linkedin_inmail"],
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    return entries


async def run_delivery_queue(
    pool,
    run_id: Optional[UUID] = None,
) -> int:
    """Build delivery queue for all outreach records without queue entries."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT o.*, l.id as lead_id, l.country, l.tier,
                      l.contact_email, l.company_name,
                      s.state
               FROM outreach o
               JOIN leads l ON o.lead_id = l.id
               JOIN signals s ON l.signal_id = s.id
               LEFT JOIN delivery_queue dq ON dq.outreach_id = o.id
               WHERE dq.id IS NULL
               ORDER BY l.tier ASC"""
        )

    count = 0
    async with pool.acquire() as conn:
        for row in rows:
            row = dict(row)

            # Suppression check
            if await should_suppress(conn, row.get("contact_email"), row.get("company_name")):
                continue

            # CAN-SPAM validation for USA leads
            if row["country"] == "USA":
                physical_address = os.environ.get("CANSPAM_PHYSICAL_ADDRESS", "")
                validation = validate_email(
                    subject=row.get("email_subject", ""),
                    body=row.get("email_touch_1", ""),
                    physical_address=physical_address,
                )
                if not validation["valid"]:
                    print(f"[delivery] CAN-SPAM validation failed for {row.get('company_name')}: {validation['errors']}")
                    continue

            tz = resolve_timezone(row["country"], row.get("state"))
            entries = build_delivery_entries(row, row, tz)

            for entry in entries:
                await conn.execute(
                    """INSERT INTO delivery_queue
                       (lead_id, outreach_id, channel, subject, message,
                        scheduled_at, timezone, status, priority,
                        compliance_basis, country)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)""",
                    entry["lead_id"], entry["outreach_id"], entry["channel"],
                    entry["subject"], entry["message"], entry["scheduled_at"],
                    entry["timezone"], entry["status"], entry["priority"],
                    entry["compliance_basis"], entry["country"],
                )
                count += 1

    return count


async def generate_daily_report(pool) -> Dict[str, Any]:
    """Generate daily pipeline JSON report."""
    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, p.name as persona_name,
                      s.project_name, s.source
               FROM leads l
               LEFT JOIN personas p ON l.persona_id = p.id
               LEFT JOIN signals s ON l.signal_id = s.id
               WHERE l.created_at > NOW() - INTERVAL '24 hours'
               ORDER BY l.intent_score DESC"""
        )

        queue = await conn.fetch(
            """SELECT dq.*, l.company_name, l.contact_name, l.contact_email
               FROM delivery_queue dq
               JOIN leads l ON dq.lead_id = l.id
               WHERE dq.scheduled_at::date = CURRENT_DATE
               ORDER BY dq.priority ASC"""
        )

    report: Dict[str, Any] = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "leads": [],
        "queue": [],
        "summary": {
            "total_leads": len(leads),
            "total_queued": len(queue),
        },
    }

    for lead in leads:
        report["leads"].append({
            "company": lead["company_name"],
            "contact": lead["contact_name"],
            "email": lead["contact_email"],
            "score": lead["intent_score"],
            "tier": lead["tier"],
            "persona": lead["persona_name"],
            "project": lead["project_name"],
            "source": lead["source"],
        })

    for item in queue:
        report["queue"].append({
            "company": item["company_name"],
            "contact": item["contact_name"],
            "channel": item["channel"],
            "subject": item["subject"],
            "message": item["message"][:200],
            "scheduled_at": item["scheduled_at"].isoformat() if item["scheduled_at"] else None,
            "priority": item["priority"],
        })

    return report
