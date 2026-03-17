"""Lead enrichment — Apollo.io, Companies House, LinkedIn, BREEAM assessor.

Runs on signals where processed=true and pre_enrichment_score > 40.
Queries multiple sources concurrently, merges results into a lead record.
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any, Dict, List, Optional
from uuid import UUID

import httpx
from bs4 import BeautifulSoup
from dotenv import load_dotenv

from pipeline import LeadRecord
from pipeline.http_client import (
    create_client,
    fetch_with_retry,
    scraper_api_get,
)

load_dotenv()

# Apollo target titles in priority order
_TARGET_TITLES = [
    "Sustainability Director",
    "ESG Manager",
    "Head of Sustainability",
    "Project Director",
    "Development Director",
    "Head of Planning",
    "Environmental Manager",
    "Chief Sustainability Officer",
]


def calculate_enrichment_score(data: Dict[str, Any]) -> int:
    """Calculate enrichment completeness score (0-100)."""
    score = 0
    if data.get("contact_email"):
        score += 30
    if data.get("contact_phone"):
        score += 10
    if data.get("contact_linkedin"):
        score += 15
    if data.get("company_size"):
        score += 10
    if data.get("company_revenue_est"):
        score += 10
    if data.get("breeam_status") and data["breeam_status"] != "none":
        score += 15
    if data.get("additional_contacts"):
        score += 10
    return min(100, score)


def merge_enrichment_data(
    apollo: Optional[Dict[str, Any]] = None,
    companies_house: Optional[Dict[str, Any]] = None,
    linkedin: Optional[Dict[str, Any]] = None,
    breeam: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Merge enrichment data from multiple sources. Apollo takes priority."""
    apollo = apollo or {}
    companies_house = companies_house or {}
    linkedin = linkedin or {}
    breeam = breeam or {}

    merged = {
        "contact_name": apollo.get("contact_name") or companies_house.get("contact_name") or linkedin.get("contact_name"),
        "contact_title": apollo.get("contact_title") or companies_house.get("contact_title") or linkedin.get("contact_title"),
        "contact_email": apollo.get("contact_email"),
        "contact_linkedin": apollo.get("contact_linkedin") or linkedin.get("contact_linkedin"),
        "contact_phone": apollo.get("contact_phone"),
        "company_size": apollo.get("company_size") or linkedin.get("company_size"),
        "company_revenue_est": apollo.get("company_revenue_est"),
        "breeam_status": breeam.get("breeam_status", "none"),
        "additional_contacts": apollo.get("additional_contacts", []) + companies_house.get("directors", []),
    }

    return merged


async def enrich_via_apollo(
    client: httpx.AsyncClient,
    company_name: str,
    company_domain: Optional[str] = None,
) -> Dict[str, Any]:
    """Enrich via Apollo.io — find contacts by company + title."""
    api_key = os.environ.get("APOLLO_API_KEY", "")
    if not api_key:
        return {}

    result: Dict[str, Any] = {}
    additional: List[Dict[str, Any]] = []

    for title in _TARGET_TITLES:
        try:
            resp = await fetch_with_retry(
                client, "POST",
                "https://api.apollo.io/v1/mixed_people/search",
                api_name="apollo",
                headers={"X-Api-Key": api_key, "Content-Type": "application/json"},
                json={
                    "q_organization_name": company_name,
                    "person_titles": [title],
                    "page": 1,
                    "per_page": 3,
                },
            )
            data = resp.json()

            for person in data.get("people", []):
                contact = {
                    "contact_name": person.get("name", ""),
                    "contact_title": person.get("title", ""),
                    "contact_email": person.get("email", ""),
                    "contact_linkedin": person.get("linkedin_url", ""),
                    "contact_phone": person.get("phone_number", ""),
                }

                if not result.get("contact_email") and contact["contact_email"]:
                    result = {
                        **contact,
                        "company_size": person.get("organization", {}).get("estimated_num_employees", ""),
                        "company_revenue_est": person.get("organization", {}).get("annual_revenue_printed", ""),
                    }
                else:
                    additional.append(contact)

        except Exception as e:
            print(f"[enrichment] Apollo error for {company_name}/{title}: {e}")
            continue

        # Stop if we found a primary contact
        if result.get("contact_email"):
            break

    result["additional_contacts"] = additional
    return result


async def enrich_via_companies_house(
    client: httpx.AsyncClient,
    company_name: str,
) -> Dict[str, Any]:
    """Enrich via Companies House — directors and charges."""
    api_key = os.environ.get("COMPANIES_HOUSE_API_KEY", "")
    if not api_key:
        return {}

    base_url = "https://api.company-information.service.gov.uk"
    result: Dict[str, Any] = {"directors": []}

    try:
        # Search for company
        resp = await fetch_with_retry(
            client, "GET",
            f"{base_url}/search/companies",
            api_name="companies_house",
            params={"q": company_name, "items_per_page": 1},
            auth=httpx.BasicAuth(api_key, ""),
        )
        data = resp.json()
        items = data.get("items", [])
        if not items:
            return result

        company_number = items[0].get("company_number", "")

        # Get officers
        officers_resp = await fetch_with_retry(
            client, "GET",
            f"{base_url}/company/{company_number}/officers",
            api_name="companies_house",
            auth=httpx.BasicAuth(api_key, ""),
        )
        officers = officers_resp.json().get("items", [])

        for officer in officers[:5]:
            result["directors"].append({
                "name": officer.get("name", ""),
                "role": officer.get("officer_role", ""),
                "appointed_on": officer.get("appointed_on", ""),
            })

        if officers:
            result["contact_name"] = officers[0].get("name", "")
            result["contact_title"] = "Director"

    except Exception as e:
        print(f"[enrichment] Companies House error for {company_name}: {e}")

    return result


async def enrich_via_linkedin(
    client: httpx.AsyncClient,
    company_name: str,
) -> Dict[str, Any]:
    """Enrich via LinkedIn company page scraping."""
    result: Dict[str, Any] = {}

    try:
        search_url = f"https://www.linkedin.com/company/{company_name.lower().replace(' ', '-')}/"
        html = await scraper_api_get(client, search_url)
        soup = BeautifulSoup(html, "html.parser")

        # Extract company size
        for el in soup.find_all(string=lambda t: t and "employees" in str(t).lower()):
            result["company_size"] = el.strip()
            break

    except Exception as e:
        print(f"[enrichment] LinkedIn error for {company_name}: {e}")

    return result


async def check_breeam_assessor(
    client: httpx.AsyncClient,
    company_name: str,
) -> Dict[str, Any]:
    """Check if company has licensed BREEAM assessors."""
    result: Dict[str, Any] = {"breeam_status": "none"}

    try:
        html = await scraper_api_get(
            client,
            f"https://www.breeam.com/find-an-assessor/?search={company_name}",
        )
        soup = BeautifulSoup(html, "html.parser")

        # Look for results indicating the company has assessors
        results_el = soup.find_all(class_=lambda c: c and "result" in str(c).lower())
        if results_el:
            result["breeam_status"] = "assessor"
            result["assessor_count"] = len(results_el)

    except Exception as e:
        print(f"[enrichment] BREEAM assessor check error for {company_name}: {e}")

    return result


async def enrich_signal(
    pool,
    signal_row: Dict[str, Any],
    run_id: Optional[UUID] = None,
    dry_run: bool = False,
) -> Optional[Dict[str, Any]]:
    """Enrich a single signal. Returns the lead data dict or None on failure."""
    company_name = signal_row["company_name"]
    country = signal_row["country"]
    signal_id = signal_row["id"]

    if dry_run:
        # Return mock enrichment data
        return {
            "signal_id": signal_id,
            "company_name": company_name,
            "country": country,
            "contact_name": signal_row.get("contact_name") or "Mock Contact",
            "contact_title": signal_row.get("contact_title") or "Sustainability Director",
            "contact_email": f"mock@{company_name.lower().replace(' ', '')}.com",
            "contact_linkedin": f"https://linkedin.com/in/mock-{company_name.lower().replace(' ', '-')}",
            "contact_phone": None,
            "company_size": "100-500",
            "company_revenue_est": "\u00a310M-\u00a350M",
            "breeam_status": "none",
            "leed_status": "none",
            "enrichment_score": 70,
            "additional_contacts": [],
            "run_id": run_id,
        }

    async with create_client() as client:
        # Run all enrichment sources concurrently
        tasks = [
            enrich_via_apollo(client, company_name),
            enrich_via_linkedin(client, company_name),
            check_breeam_assessor(client, company_name),
        ]

        # Companies House only for UK
        if country == "UK":
            tasks.append(enrich_via_companies_house(client, company_name))

        results = await asyncio.gather(*tasks, return_exceptions=True)

    apollo_data = results[0] if not isinstance(results[0], Exception) else {}
    linkedin_data = results[1] if not isinstance(results[1], Exception) else {}
    breeam_data = results[2] if not isinstance(results[2], Exception) else {}
    ch_data = results[3] if len(results) > 3 and not isinstance(results[3], Exception) else {}

    merged = merge_enrichment_data(
        apollo=apollo_data,
        companies_house=ch_data,
        linkedin=linkedin_data,
        breeam=breeam_data,
    )

    # Determine leed_status from signal raw_data
    raw = signal_row.get("raw_data", {})
    if isinstance(raw, str):
        raw = json.loads(raw)
    leed_status = "none"
    if raw.get("leed_level"):
        leed_status = "certified"
    elif signal_row.get("source") == "leed":
        leed_status = "registered"

    enrichment_score = calculate_enrichment_score(merged)

    return {
        "signal_id": signal_id,
        "company_name": company_name,
        "country": country,
        "contact_name": merged.get("contact_name"),
        "contact_title": merged.get("contact_title"),
        "contact_email": merged.get("contact_email"),
        "contact_linkedin": merged.get("contact_linkedin"),
        "contact_phone": merged.get("contact_phone"),
        "company_size": str(merged.get("company_size", "")) or None,
        "company_revenue_est": str(merged.get("company_revenue_est", "")) or None,
        "breeam_status": merged.get("breeam_status", "none"),
        "leed_status": leed_status,
        "enrichment_score": enrichment_score,
        "additional_contacts": merged.get("additional_contacts", []),
        "run_id": run_id,
    }


async def run_enrichment(
    pool,
    run_id: Optional[UUID] = None,
    dry_run: bool = False,
) -> int:
    """Enrich all qualifying signals. Returns count of enriched leads."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT * FROM signals
               WHERE processed = TRUE
                 AND enriched = FALSE
                 AND pre_enrichment_score > 40
               ORDER BY pre_enrichment_score DESC"""
        )

    count = 0
    for row in rows:
        lead_data = await enrich_signal(pool, dict(row), run_id, dry_run)
        if lead_data is None:
            continue

        async with pool.acquire() as conn:
            # Upsert lead
            await conn.execute(
                """INSERT INTO leads
                   (signal_id, company_name, country, contact_name, contact_title,
                    contact_email, contact_linkedin, contact_phone,
                    company_size, company_revenue_est,
                    breeam_status, leed_status, enrichment_score,
                    project_details, run_id)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14::jsonb, $15)
                   ON CONFLICT (signal_id) DO UPDATE SET
                     contact_name = EXCLUDED.contact_name,
                     contact_email = EXCLUDED.contact_email,
                     contact_linkedin = EXCLUDED.contact_linkedin,
                     contact_phone = EXCLUDED.contact_phone,
                     company_size = EXCLUDED.company_size,
                     company_revenue_est = EXCLUDED.company_revenue_est,
                     breeam_status = EXCLUDED.breeam_status,
                     leed_status = EXCLUDED.leed_status,
                     enrichment_score = EXCLUDED.enrichment_score,
                     run_id = EXCLUDED.run_id""",
                lead_data["signal_id"], lead_data["company_name"], lead_data["country"],
                lead_data["contact_name"], lead_data["contact_title"],
                lead_data["contact_email"], lead_data["contact_linkedin"],
                lead_data["contact_phone"], lead_data["company_size"],
                lead_data["company_revenue_est"],
                lead_data["breeam_status"], lead_data["leed_status"],
                lead_data["enrichment_score"],
                json.dumps(lead_data.get("additional_contacts", [])),
                lead_data["run_id"],
            )

            # Mark signal as enriched
            await conn.execute(
                "UPDATE signals SET enriched = TRUE WHERE id = $1",
                row["id"],
            )

        count += 1

    return count
