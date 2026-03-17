"""AI outreach generation via Claude API.

Generates hyper-personalized multi-touch sequences.
Tier 1 -> Opus, Tier 2-3 -> Sonnet.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Dict, List, Optional
from uuid import UUID

import anthropic
from dotenv import load_dotenv

load_dotenv()

_NEGATIVE_PATTERNS = [
    "inferior", "worse than", "poor quality", "avoid LEED",
    "LEED is bad", "LEED fails", "LEED cannot", "LEED doesn't",
    "don't use LEED", "switch away from LEED",
]


def select_model(tier: int) -> str:
    """Select Claude model based on lead tier."""
    if tier == 1:
        return "claude-opus-4-6"
    return "claude-sonnet-4-6"


def build_system_prompt() -> str:
    """Build the system prompt for outreach generation."""
    return """You are a senior business development manager at BRE Group, the organization behind BREEAM \u2014 the world's leading building sustainability certification used on over 600,000 buildings globally in 90+ countries.

Key BREEAM statistics to use naturally (don't list them all):
- 3-12% rental premium for BREEAM certified buildings
- 8-10% sale price premium
- 600,000+ registered buildings globally
- BREEAM mandatory for >\u00a32M public sector projects in the UK
- North America certifications grew 90%+ in 2025
- BREEAM accepted by GRESB, UNPRI, EU Taxonomy

Writing style:
- Professional but not corporate/stiff \u2014 built environment professionals respond to peers, not salespeople
- Specific \u2014 reference their exact project/trigger event
- Evidence-based \u2014 use real statistics where natural
- Brief \u2014 first touch under 150 words, follow-ups under 100 words
- Never mention competitors negatively \u2014 position BREEAM's strengths, not others' weaknesses
- Always end with a low-friction CTA (15-minute call, not a demo)

Output MUST be valid JSON with exactly these keys:
email_subject, email_touch_1, email_touch_2, email_touch_3, linkedin_connect, linkedin_inmail"""


def build_user_prompt(
    persona: str,
    trigger_event: str,
    company_name: str,
    project_name: Optional[str],
    project_size: Optional[str],
    location: Optional[str],
    contact_name: Optional[str],
    contact_title: Optional[str],
    pain_point: str,
    bre_product_fit: List[str],
    country: str,
) -> str:
    """Build the user prompt with all lead variables."""
    language = "UK English" if country == "UK" else "American English"
    product = ", ".join(bre_product_fit) if bre_product_fit else "BREEAM"

    return f"""Generate personalized outreach for this lead:

PERSONA: {persona}
TRIGGER EVENT: {trigger_event}
COMPANY: {company_name}
PROJECT: {project_name or 'N/A'}
PROJECT SIZE: {project_size or 'N/A'}
LOCATION: {location or 'N/A'}
CONTACT NAME: {contact_name or 'the sustainability team'}
CONTACT TITLE: {contact_title or 'N/A'}
PAIN POINT: {pain_point}
BRE PRODUCT FIT: {product}
LANGUAGE: {language}

Requirements:
- email_subject: under 60 characters, specific to the trigger event
- email_touch_1: first touch, under 150 words, reference the specific trigger
- email_touch_2: day 5 follow-up, different angle, under 100 words
- email_touch_3: day 14, value-add content, under 100 words
- linkedin_connect: under 300 characters
- linkedin_inmail: under 400 characters

Output valid JSON only."""


def validate_outreach(outreach: Dict[str, Any]) -> Dict[str, Any]:
    """Validate outreach content against constraints."""
    errors: List[str] = []

    # Subject line
    subject = outreach.get("email_subject", "")
    if len(subject) > 60:
        errors.append("email_subject")

    # Word counts
    t1 = outreach.get("email_touch_1", "")
    if len(t1.split()) > 150:
        errors.append("email_touch_1_too_long")

    t2 = outreach.get("email_touch_2", "")
    if len(t2.split()) > 100:
        errors.append("email_touch_2_too_long")

    t3 = outreach.get("email_touch_3", "")
    if len(t3.split()) > 100:
        errors.append("email_touch_3_too_long")

    # Character counts
    lc = outreach.get("linkedin_connect", "")
    if len(lc) > 300:
        errors.append("linkedin_connect_too_long")

    li = outreach.get("linkedin_inmail", "")
    if len(li) > 400:
        errors.append("linkedin_inmail_too_long")

    # Competitor negativity check
    all_text = f"{t1} {t2} {t3} {lc} {li}".lower()
    for pattern in _NEGATIVE_PATTERNS:
        if pattern.lower() in all_text:
            errors.append("competitor_negativity")
            break

    # CTA check — at least one touch should have a call-to-action
    cta_words = ["call", "chat", "connect", "meeting", "discuss", "conversation", "minutes"]
    has_cta = any(w in all_text for w in cta_words)
    if not has_cta:
        errors.append("missing_cta")

    return {"valid": len(errors) == 0, "errors": errors}


async def generate_outreach_for_lead(
    lead: Dict[str, Any],
    persona: Dict[str, Any],
    signal: Dict[str, Any],
    dry_run: bool = False,
) -> Optional[Dict[str, Any]]:
    """Generate outreach for a single lead via Claude API.

    Returns outreach dict or None on failure.
    """
    tier = lead.get("tier", 3)
    model = select_model(tier)
    country = lead.get("country", "UK")

    # Build trigger event description
    raw_data = signal.get("raw_data", {})
    if isinstance(raw_data, str):
        raw_data = json.loads(raw_data)
    trigger = raw_data.get("text", signal.get("signal_type", ""))

    user_prompt = build_user_prompt(
        persona=persona.get("name", ""),
        trigger_event=trigger[:300],
        company_name=lead.get("company_name", ""),
        project_name=signal.get("project_name"),
        project_size=str(signal.get("project_size_sqm", "")) + " sqm" if signal.get("project_size_sqm") else None,
        location=lead.get("location") or signal.get("location"),
        contact_name=lead.get("contact_name"),
        contact_title=lead.get("contact_title"),
        pain_point=persona.get("pain_points", [""])[0] if persona.get("pain_points") else "",
        bre_product_fit=lead.get("bre_product_fit", []),
        country=country,
    )

    if dry_run:
        api_key = os.environ.get("ANTHROPIC_API_KEY")
        if not api_key:
            # Return template placeholders
            return {
                "email_subject": f"BREEAM for {lead.get('company_name', 'your project')}",
                "email_touch_1": f"[Template: First touch for {persona.get('name', 'lead')}]",
                "email_touch_2": "[Template: Day 5 follow-up]",
                "email_touch_3": "[Template: Day 14 value-add]",
                "linkedin_connect": f"[Template: LinkedIn connect for {lead.get('company_name', '')}]",
                "linkedin_inmail": "[Template: LinkedIn InMail]",
                "model_used": "template",
            }

    client = anthropic.AsyncAnthropic()

    for attempt in range(2):  # max 1 retry
        try:
            response = await client.messages.create(
                model=model,
                max_tokens=2000,
                system=build_system_prompt(),
                messages=[{"role": "user", "content": user_prompt}],
            )

            text = response.content[0].text
            # Parse JSON from response
            outreach = json.loads(text)

            validation = validate_outreach(outreach)
            if validation["valid"]:
                outreach["model_used"] = model
                return outreach

            if attempt == 0:
                # Retry with feedback
                user_prompt += f"\n\nPREVIOUS OUTPUT FAILED VALIDATION: {validation['errors']}. Fix these issues."
                continue
            else:
                print(f"[outreach] Validation failed after retry: {validation['errors']}")
                outreach["model_used"] = model
                return outreach  # return anyway, flag for review

        except (json.JSONDecodeError, IndexError, KeyError) as e:
            print(f"[outreach] Parse error (attempt {attempt + 1}): {e}")
            if attempt == 0:
                continue
            return None
        except Exception as e:
            print(f"[outreach] API error: {e}")
            return None

    return None


async def run_outreach_generation(
    pool,
    run_id: Optional[UUID] = None,
    dry_run: bool = False,
) -> int:
    """Generate outreach for all enriched leads without existing outreach."""
    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.raw_data as signal_raw_data, s.project_name as signal_project_name,
                      s.project_size_sqm as signal_project_size_sqm,
                      s.location as signal_location, s.source as signal_source
               FROM leads l
               JOIN signals s ON l.signal_id = s.id
               LEFT JOIN outreach o ON o.lead_id = l.id
               WHERE l.persona_id IS NOT NULL
                 AND l.tier IS NOT NULL
                 AND o.id IS NULL
               ORDER BY l.tier ASC, l.intent_score DESC"""
        )

        # Load persona data
        personas: Dict[int, Dict[str, Any]] = {}
        rows = await conn.fetch("SELECT * FROM personas")
        for r in rows:
            personas[r["id"]] = dict(r)

    sem = asyncio.Semaphore(5)
    count = 0

    async def process_lead(lead_row):
        nonlocal count
        lead = dict(lead_row)
        persona = personas.get(lead.get("persona_id"))
        if not persona:
            return

        signal = {
            "raw_data": lead.pop("signal_raw_data", {}),
            "project_name": lead.pop("signal_project_name", None),
            "project_size_sqm": lead.pop("signal_project_size_sqm", None),
            "location": lead.pop("signal_location", None),
            "source": lead.pop("signal_source", None),
        }

        async with sem:
            outreach = await generate_outreach_for_lead(lead, persona, signal, dry_run)

        if outreach is None:
            return

        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO outreach
                   (lead_id, persona_id, model_used, email_subject,
                    email_touch_1, email_touch_2, email_touch_3,
                    linkedin_connect, linkedin_inmail)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)""",
                lead["id"], lead["persona_id"], outreach.get("model_used", "unknown"),
                outreach.get("email_subject"), outreach.get("email_touch_1"),
                outreach.get("email_touch_2"), outreach.get("email_touch_3"),
                outreach.get("linkedin_connect"), outreach.get("linkedin_inmail"),
            )
        count += 1

    # Process Tier 1 sequentially (Opus rate limits), others concurrently
    tier1 = [l for l in leads if l["tier"] == 1]
    others = [l for l in leads if l["tier"] != 1]

    for lead in tier1:
        await process_lead(lead)

    if others:
        await asyncio.gather(*[process_lead(l) for l in others])

    return count
