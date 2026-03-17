"""Buyer persona matching — 7 BRE Group personas.

Each persona has a match function returning confidence 0.0-1.0.
"""

from __future__ import annotations

from typing import Any

PERSONAS = {
    1: {
        "name": "The Green Finance Borrower",
        "keywords": ["green bond", "sustainability-linked loan", "ESG covenant", "green finance", "sustainable finance", "green mortgage"],
        "source_boost": {"green_finance": 0.3},
        "country_boost": {},
        "product_fit": ["breeam_new", "breeam_inuse"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
    2: {
        "name": "The Planning Permission Pursuer",
        "keywords": ["planning application", "planning permission", "local planning authority", "LPA", "planning condition"],
        "source_boost": {"planning": 0.4},
        "country_boost": {"UK": 0.2},
        "product_fit": ["breeam_new"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
    3: {
        "name": "The ESG Report Builder",
        "keywords": ["ESG report", "sustainability report", "net zero", "TCFD", "carbon disclosure", "GRESB", "sustainability index"],
        "source_boost": {"green_finance": 0.2, "sec_edgar": 0.2},
        "country_boost": {},
        "product_fit": ["breeam_inuse"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
    4: {
        "name": "The LEED Switcher",
        "keywords": ["LEED", "LEED certified", "LEED registered", "USGBC", "dual certification"],
        "source_boost": {"leed": 0.4, "sec_edgar": 0.2},
        "country_boost": {"USA": 0.2},
        "product_fit": ["breeam_new"],
        "leed_status_boost": {"certified": 0.4, "registered": 0.3},
        "breeam_status_boost": {},
    },
    5: {
        "name": "The Asset Value Maximizer",
        "keywords": ["REIT", "real estate fund", "portfolio", "asset value", "refinance", "commercial property", "investment fund"],
        "source_boost": {"sec_edgar": 0.3},
        "country_boost": {},
        "product_fit": ["breeam_inuse"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
    6: {
        "name": "The Public Sector Complier",
        "keywords": ["government", "public sector", "NHS", "housing association", "council", "Homes England", "HM Treasury", "Green Book"],
        "source_boost": {"contracts": 0.4},
        "country_boost": {"UK": 0.2},
        "product_fit": ["academy"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
    7: {
        "name": "The Industrial ESG Pioneer",
        "keywords": ["industrial", "logistics", "warehouse", "distribution centre", "distribution center", "3PL", "triple-net lease"],
        "source_boost": {"permits": 0.3},
        "country_boost": {"USA": 0.2},
        "product_fit": ["breeam_new"],
        "leed_status_boost": {},
        "breeam_status_boost": {},
    },
}


def _keyword_score(text: str, keywords: list[str]) -> float:
    if not text:
        return 0.0
    text_lower = text.lower()
    matches = sum(1 for kw in keywords if kw.lower() in text_lower)
    if not matches:
        return 0.0
    return min(1.0, matches / max(2, len(keywords) * 0.4))


def _score_persona(persona_id: int, signal: dict[str, Any], lead: dict[str, Any]) -> float:
    persona = PERSONAS[persona_id]
    text = str(signal.get("raw_data", {}).get("text", ""))
    source = signal.get("source", "")
    country = signal.get("country", "")

    confidence = 0.0
    kw_score = _keyword_score(text, persona["keywords"])
    confidence += kw_score * 0.5
    confidence += persona["source_boost"].get(source, 0.0)
    confidence += persona["country_boost"].get(country, 0.0)

    leed = lead.get("leed_status", "none")
    confidence += persona["leed_status_boost"].get(leed, 0.0)
    breeam = lead.get("breeam_status", "none")
    confidence += persona["breeam_status_boost"].get(breeam, 0.0)

    return min(1.0, confidence)


def match_persona(signal: dict[str, Any], lead: dict[str, Any]) -> dict[str, Any]:
    scores = {}
    for pid in PERSONAS:
        scores[pid] = _score_persona(pid, signal, lead)

    ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
    best_id, best_conf = ranked[0]

    all_matches = [
        {"persona_id": pid, "confidence": conf}
        for pid, conf in ranked
        if conf > 0.1
    ]

    needs_review = best_conf < 0.3

    return {
        "persona_id": best_id,
        "confidence": round(best_conf, 3),
        "product_fit": PERSONAS[best_id]["product_fit"],
        "needs_review": needs_review,
        "all_matches": all_matches,
    }
