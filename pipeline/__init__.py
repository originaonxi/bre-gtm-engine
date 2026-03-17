"""BRE GTM Engine pipeline — shared types."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional
from uuid import UUID, uuid4


@dataclass
class SignalRecord:
    """A raw signal from any source."""
    country: str  # 'UK' or 'USA'
    source: str
    signal_type: str
    company_name: str
    project_name: Optional[str] = None
    project_size_sqm: Optional[float] = None
    location: Optional[str] = None
    postcode: Optional[str] = None
    state: Optional[str] = None
    contact_name: Optional[str] = None
    contact_title: Optional[str] = None
    raw_data: dict[str, Any] = field(default_factory=dict)
    run_id: Optional[UUID] = None


@dataclass
class LeadRecord:
    """An enriched lead ready for persona matching and outreach."""
    signal_id: UUID
    company_name: str
    country: str
    company_size: Optional[str] = None
    company_revenue_est: Optional[str] = None
    contact_name: Optional[str] = None
    contact_title: Optional[str] = None
    contact_email: Optional[str] = None
    contact_linkedin: Optional[str] = None
    contact_phone: Optional[str] = None
    location: Optional[str] = None
    breeam_status: str = "none"
    leed_status: str = "none"
    project_details: dict[str, Any] = field(default_factory=dict)
    enrichment_score: int = 0
    run_id: Optional[UUID] = None


async def upsert_signals(pool, signals: list) -> int:
    """Upsert signals into the database. Returns count of upserted rows."""
    if not signals:
        return 0

    import json as _json
    count = 0
    async with pool.acquire() as conn:
        for s in signals:
            await conn.execute(
                """INSERT INTO signals
                   (country, source, signal_type, company_name, project_name,
                    project_size_sqm, location, postcode, state,
                    contact_name, contact_title, raw_data, run_id)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13)
                   ON CONFLICT (source, company_name, project_name)
                   DO UPDATE SET raw_data = EXCLUDED.raw_data,
                                 updated_at = NOW(),
                                 run_id = EXCLUDED.run_id""",
                s.country, s.source, s.signal_type, s.company_name, s.project_name,
                s.project_size_sqm, s.location, s.postcode, s.state,
                s.contact_name, s.contact_title, _json.dumps(s.raw_data), s.run_id,
            )
            count += 1

    return count
