"""Performance tracking and scoring recalibration.

Aggregates reply/meeting rates by persona, source, touch.
Recalibrates scoring weights when thresholds are met.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID


async def compute_metrics(pool) -> Dict[str, Any]:
    """Compute all performance metrics from outreach and delivery data."""
    async with pool.acquire() as conn:
        # Reply rates by persona
        reply_by_persona = await conn.fetch(
            """SELECT p.name as persona, p.id as persona_id,
                      COUNT(*) as total,
                      COUNT(o.replied_at) as replied,
                      COUNT(o.meeting_booked_at) as meetings
               FROM outreach o
               JOIN personas p ON o.persona_id = p.id
               GROUP BY p.id, p.name"""
        )

        # Reply rates by signal source
        reply_by_source = await conn.fetch(
            """SELECT s.source,
                      COUNT(*) as total,
                      COUNT(o.replied_at) as replied,
                      COUNT(o.meeting_booked_at) as meetings
               FROM outreach o
               JOIN leads l ON o.lead_id = l.id
               JOIN signals s ON l.signal_id = s.id
               GROUP BY s.source"""
        )

        # Reply rates by touch
        reply_by_touch = await conn.fetch(
            """SELECT
                 COUNT(CASE WHEN dq.channel = 'email' AND dq.scheduled_at = (
                   SELECT MIN(dq2.scheduled_at) FROM delivery_queue dq2
                   WHERE dq2.outreach_id = dq.outreach_id AND dq2.channel = 'email'
                 ) THEN 1 END) as touch_1_total,
                 COUNT(CASE WHEN dq.status = 'replied' AND dq.channel = 'email' AND dq.scheduled_at = (
                   SELECT MIN(dq2.scheduled_at) FROM delivery_queue dq2
                   WHERE dq2.outreach_id = dq.outreach_id AND dq2.channel = 'email'
                 ) THEN 1 END) as touch_1_replied
               FROM delivery_queue dq"""
        )

        # Reply rates by country
        reply_by_country = await conn.fetch(
            """SELECT l.country,
                      COUNT(*) as total,
                      COUNT(o.replied_at) as replied,
                      COUNT(o.meeting_booked_at) as meetings
               FROM outreach o
               JOIN leads l ON o.lead_id = l.id
               GROUP BY l.country"""
        )

        # Best subject lines
        best_subjects = await conn.fetch(
            """SELECT o.email_subject, COUNT(o.replied_at) as replies
               FROM outreach o
               WHERE o.replied_at IS NOT NULL
               GROUP BY o.email_subject
               ORDER BY replies DESC
               LIMIT 10"""
        )

        # Total counts for recalibration thresholds
        total_replies = await conn.fetchval(
            "SELECT COUNT(*) FROM outreach WHERE replied_at IS NOT NULL"
        )
        total_meetings = await conn.fetchval(
            "SELECT COUNT(*) FROM outreach WHERE meeting_booked_at IS NOT NULL"
        )

    return {
        "reply_by_persona": [dict(r) for r in reply_by_persona],
        "reply_by_source": [dict(r) for r in reply_by_source],
        "reply_by_touch": [dict(r) for r in reply_by_touch],
        "reply_by_country": [dict(r) for r in reply_by_country],
        "best_subjects": [dict(r) for r in best_subjects],
        "total_replies": total_replies,
        "total_meetings": total_meetings,
    }


async def recalibrate_scoring_weights(pool, metrics: Dict[str, Any]) -> bool:
    """Recalibrate scoring weights based on reply rates per source.

    Only runs when total_replies >= 50. Returns True if weights were updated.
    """
    if metrics["total_replies"] < 50:
        return False

    source_data = metrics["reply_by_source"]
    if not source_data:
        return False

    # Calculate reply rate per source
    rates: Dict[str, float] = {}
    for row in source_data:
        total = row["total"]
        if total > 0:
            rates[row["source"]] = row["replied"] / total

    if not rates:
        return False

    # Normalize: average rate = 1.0, above average > 1.0, below < 1.0
    avg_rate = sum(rates.values()) / len(rates) if rates else 1.0
    if avg_rate == 0:
        return False

    weights = {source: rate / avg_rate for source, rate in rates.items()}

    # Map source names to scoring dimensions
    source_to_dimension = {
        "planning": "project_signal_strength",
        "permits": "project_signal_strength",
        "companies_house": "project_signal_strength",
        "contracts": "project_signal_strength",
        "green_finance": "esg_mandate",
        "sec_edgar": "competitor_awareness",
        "leed": "competitor_awareness",
        "linkedin": "project_signal_strength",
    }

    # Store updated weights
    now = datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        for source, weight in weights.items():
            dim = source_to_dimension.get(source)
            if dim:
                await conn.execute(
                    """INSERT INTO performance_metrics
                       (metric_type, dimension, value, sample_size, period_end, created_at)
                       VALUES ('scoring_weight', $1, $2, $3, $4, $5)""",
                    dim, weight,
                    sum(r["total"] for r in source_data),
                    now, now,
                )

    return True


async def recalibrate_persona_confidence(pool, metrics: Dict[str, Any]) -> bool:
    """Recalibrate persona confidence baselines based on meeting rates.

    Only runs when total_meetings >= 20.
    """
    if metrics["total_meetings"] < 20:
        return False

    persona_data = metrics["reply_by_persona"]
    if not persona_data:
        return False

    now = datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        for row in persona_data:
            total = row["total"]
            if total > 0:
                meeting_rate = row["meetings"] / total
                await conn.execute(
                    """INSERT INTO performance_metrics
                       (metric_type, dimension, value, sample_size, period_end, created_at)
                       VALUES ('persona_confidence_baseline', $1, $2, $3, $4, $5)""",
                    row["persona"].lower().replace(" ", "_"),
                    meeting_rate, total, now, now,
                )

    return True


async def run_feedback_loop(pool) -> Dict[str, Any]:
    """Run the full feedback loop: compute metrics, recalibrate if thresholds met."""
    metrics = await compute_metrics(pool)

    weights_updated = await recalibrate_scoring_weights(pool, metrics)
    confidence_updated = await recalibrate_persona_confidence(pool, metrics)

    report: Dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "metrics": metrics,
        "recalibration": {
            "scoring_weights_updated": weights_updated,
            "persona_confidence_updated": confidence_updated,
        },
    }

    return report
