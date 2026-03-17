"""GDPR compliance handlers for UK/EU leads."""

import json
from datetime import datetime, timedelta, timezone
from typing import Any


def generate_lia() -> str:
    """Generate a Legitimate Interest Assessment for BRE Group's outreach."""
    return """# Legitimate Interest Assessment — BRE Group B2B Outreach

## Controller
BRE Group Ltd, Bucknalls Lane, Watford, Hertfordshire, WD25 9XX, United Kingdom

## Purpose
Contacting business professionals at companies showing signals of needing building sustainability certification (BREEAM), to offer relevant BRE Group products and services.

## Legitimate Interest Identified
BRE Group has a legitimate interest in marketing its BREEAM certification, training (BRE Academy), software (SmartWaste), and consulting services to businesses that demonstrate an active need through publicly available signals (planning applications, public contract tenders, regulatory filings, job postings).

## Necessity
Direct outreach to relevant decision-makers is necessary because:
- BREEAM certification decisions are made early in project lifecycle (12-18 months before build)
- Waiting for inbound enquiries misses the optimal engagement window
- The specific project/trigger-based approach ensures relevance

## Balancing Test
**Data subject's reasonable expectations:** Business professionals in sustainability/ESG/development roles at companies filing public planning applications, tendering for public contracts, or making public ESG commitments would reasonably expect to receive relevant commercial communications about sustainability certification.

**Impact on data subject:** Minimal — professional email to work address about a product directly relevant to their publicly signalled business need. Low frequency (max 3 touches over 14 days). Easy opt-out.

**Safeguards:**
- Only contacting business professionals at their work addresses
- Only reaching out when a specific, relevant trigger event has been identified
- Maximum 3 email touches per lead per 21-day period
- Immediate opt-out processing (same business day)
- Data retention: 24 months maximum if no engagement
- Subject Access Request handling within 30 days
- No data sharing with third parties for marketing

## Conclusion
The legitimate interest basis is appropriate for this processing. The processing is necessary, proportionate, and respects the rights of the data subjects.

**Assessment date:** {date}
**Assessed by:** BRE Group Marketing Operations
""".format(date=datetime.now(timezone.utc).strftime("%Y-%m-%d"))


async def handle_opt_out(conn, email: str) -> None:
    """Add email to suppression list immediately. Idempotent."""
    await conn.execute(
        """INSERT INTO suppression_list (email, reason, added_by)
           VALUES ($1, 'opt_out', 'system')
           ON CONFLICT (email) DO NOTHING""",
        email,
    )


async def check_retention(conn, days: int = 730) -> list[dict[str, Any]]:
    """Find leads older than `days` with no engagement. Returns list of flagged leads."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    rows = await conn.fetch(
        """SELECT l.id, l.contact_email, l.company_name, l.created_at
           FROM leads l
           LEFT JOIN outreach o ON o.lead_id = l.id
           WHERE l.created_at < $1
             AND (o.replied_at IS NULL AND o.meeting_booked_at IS NULL)""",
        cutoff,
    )
    return [dict(r) for r in rows]


async def handle_sar(conn, email: str) -> dict[str, Any]:
    """Subject Access Request: export all data held for an email address."""
    leads = await conn.fetch(
        "SELECT * FROM leads WHERE contact_email = $1", email
    )
    signals = []
    for lead in leads:
        if lead["signal_id"]:
            sig = await conn.fetchrow(
                "SELECT * FROM signals WHERE id = $1", lead["signal_id"]
            )
            if sig:
                signals.append(dict(sig))

    outreach = await conn.fetch(
        """SELECT o.* FROM outreach o
           JOIN leads l ON o.lead_id = l.id
           WHERE l.contact_email = $1""",
        email,
    )
    delivery = await conn.fetch(
        """SELECT d.* FROM delivery_queue d
           JOIN leads l ON d.lead_id = l.id
           WHERE l.contact_email = $1""",
        email,
    )
    suppression = await conn.fetchrow(
        "SELECT * FROM suppression_list WHERE email = $1", email
    )

    def serialize(rows):
        result = []
        for r in rows:
            d = dict(r)
            for k, v in d.items():
                if isinstance(v, (datetime,)):
                    d[k] = v.isoformat()
                elif not isinstance(v, (str, int, float, bool, type(None), list, dict)):
                    d[k] = str(v)
            result.append(d)
        return result

    return {
        "email": email,
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "leads": serialize(leads),
        "signals": serialize(signals),
        "outreach": serialize(outreach),
        "delivery_queue": serialize(delivery),
        "suppression": dict(suppression) if suppression else None,
    }


def privacy_notice_footer() -> str:
    """Return privacy notice text for UK/EU email footers."""
    return (
        "---\n"
        "BRE Group Ltd, Bucknalls Lane, Watford, WD25 9XX, UK\n"
        "You are receiving this because your organisation has shown signals "
        "relevant to building sustainability certification.\n"
        "To opt out of future communications, reply with 'unsubscribe' or "
        "contact dataprotection@bregroup.com.\n"
        "Privacy policy: https://www.bregroup.com/privacy-policy"
    )
