"""Intent scoring — two-pass design.

Pass 1 (pre-enrichment): Dimensions 1, 2, 3, 5 → max 80 points.
Pass 2 (post-enrichment): Adds Dimension 4 (reachability) → max 100.
"""

from __future__ import annotations

from typing import Any

DEFAULT_WEIGHTS: dict[str, float] = {
    "project_signal_strength": 1.0,
    "esg_mandate": 1.0,
    "competitor_awareness": 1.0,
    "decision_maker_reachability": 1.0,
    "project_scale": 1.0,
}

_GREEN_FINANCE_KW = ["green bond", "sustainability-linked loan", "green finance", "sustainable finance", "green mortgage", "ESG covenant"]
_NET_ZERO_KW = ["net zero", "carbon neutral", "net-zero", "carbon zero"]
_ESG_REPORT_KW = ["ESG report", "sustainability report", "TCFD", "carbon disclosure"]
_INVESTOR_PRESSURE_KW = ["investor ESG", "board ESG", "shareholder sustainability"]
_LEED_KW = ["LEED", "USGBC", "LEED Gold", "LEED Platinum", "LEED Silver", "LEED certified"]
_CERT_GENERIC_KW = ["sustainability certification", "green certification", "building certification", "environmental certification"]
_SUSTAINABILITY_TITLES = ["sustainability", "esg", "environmental", "green building"]


def _text_contains_any(text: str, keywords: list[str]) -> bool:
    text_lower = text.lower()
    return any(kw.lower() in text_lower for kw in keywords)


def score_project_signal_strength(signal: dict[str, Any], weight: float = 1.0) -> int:
    """Dimension 1: Project signal strength (0-20)."""
    source = signal.get("source", "")
    raw = signal.get("raw_data", {})
    score = 0

    if source == "planning":
        size = raw.get("project_size_sqm", 0) or 0
        score = 20 if size > 5000 else 15 if size >= 1000 else 5
    elif source == "permits":
        value = raw.get("permit_value", 0) or 0
        score = 18 if value > 5_000_000 else 10 if value > 1_000_000 else 5
    elif source == "companies_house":
        sic = raw.get("sic_codes", [])
        if any(s.startswith("411") for s in sic):
            score = 12
        else:
            score = 5
    elif source == "linkedin":
        title = raw.get("job_title", "")
        if _text_contains_any(title, _SUSTAINABILITY_TITLES):
            score = 10
        else:
            score = 5
    elif source in ("green_finance", "sec_edgar", "leed", "contracts"):
        score = 5

    return min(20, int(score * weight))


def score_esg_mandate(raw_data: dict[str, Any], weight: float = 1.0) -> int:
    """Dimension 2: ESG mandate signal (0-20)."""
    text = str(raw_data.get("text", ""))
    score = 0

    if _text_contains_any(text, _GREEN_FINANCE_KW):
        score = 20
    elif _text_contains_any(text, _NET_ZERO_KW):
        score = 18
    elif _text_contains_any(text, _INVESTOR_PRESSURE_KW):
        score = 15
    elif _text_contains_any(text, _ESG_REPORT_KW):
        score = 10

    return min(20, int(score * weight))


def score_competitor_awareness(raw_data: dict[str, Any], weight: float = 1.0) -> int:
    """Dimension 3: Competitor awareness (0-20)."""
    text = str(raw_data.get("text", ""))
    score = 5

    if _text_contains_any(text, _LEED_KW):
        score = 20
    elif _text_contains_any(text, _CERT_GENERIC_KW):
        score = 15

    return min(20, int(score * weight))


def score_decision_maker_reachability(lead: dict[str, Any], weight: float = 1.0) -> int:
    """Dimension 4: Decision maker reachability (0-20). Post-enrichment only."""
    score = 0

    if lead.get("contact_email"):
        title = str(lead.get("contact_title", ""))
        if _text_contains_any(title, _SUSTAINABILITY_TITLES):
            score = 20
        else:
            score = 15
    elif lead.get("contact_linkedin"):
        score = 15
    elif lead.get("company_domain"):
        score = 8

    return min(20, int(score * weight))


def score_project_scale(raw_data: dict[str, Any], weight: float = 1.0) -> int:
    """Dimension 5: Project scale / deal value (0-20)."""
    value = raw_data.get("project_value", 0) or 0
    if not value:
        value = raw_data.get("permit_value", 0) or 0
    if not value:
        value = raw_data.get("contract_value", 0) or 0

    if value > 50_000_000:
        score = 20
    elif value > 10_000_000:
        score = 15
    elif value > 2_000_000:
        score = 10
    else:
        score = 5

    return min(20, int(score * weight))


def score_pre_enrichment(
    signal: dict[str, Any],
    weights: dict[str, float] | None = None,
) -> int:
    """Pass 1: Score dimensions 1, 2, 3, 5 (max 80)."""
    w = weights or DEFAULT_WEIGHTS
    raw = signal.get("raw_data", {})

    d1 = score_project_signal_strength(signal, w.get("project_signal_strength", 1.0))
    d2 = score_esg_mandate(raw, w.get("esg_mandate", 1.0))
    d3 = score_competitor_awareness(raw, w.get("competitor_awareness", 1.0))
    d5 = score_project_scale(raw, w.get("project_scale", 1.0))

    return min(80, d1 + d2 + d3 + d5)


def score_post_enrichment(
    pre_enrichment_score: int,
    lead: dict[str, Any],
    weights: dict[str, float] | None = None,
) -> int:
    """Pass 2: Add dimension 4 to get final score (max 100)."""
    w = weights or DEFAULT_WEIGHTS
    d4 = score_decision_maker_reachability(lead, w.get("decision_maker_reachability", 1.0))
    return min(100, pre_enrichment_score + d4)


def compute_tier(intent_score: int) -> int:
    """Compute tier from intent score."""
    if intent_score >= 80:
        return 1
    elif intent_score >= 60:
        return 2
    elif intent_score >= 40:
        return 3
    else:
        return 4


async def load_scoring_weights(pool) -> dict[str, float]:
    """Load recalibrated weights from performance_metrics, or return defaults."""
    weights = dict(DEFAULT_WEIGHTS)
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT dimension, value FROM performance_metrics
               WHERE metric_type = 'scoring_weight'
               ORDER BY created_at DESC"""
        )
        seen = set()
        for row in rows:
            dim = row["dimension"]
            if dim not in seen and dim in weights:
                weights[dim] = float(row["value"])
                seen.add(dim)
    return weights
