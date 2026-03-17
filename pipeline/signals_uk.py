"""UK signal ingestion — 5 sources.

1. UK Planning Portal + local authority portals (ScraperAPI)
2. Companies House API (REST, key required)
3. Contracts Finder UK (gov.uk REST, no key)
4. Green Finance/ESG News (SerpAPI)
5. LinkedIn Jobs UK (ScraperAPI)
"""

from __future__ import annotations

import asyncio
import os
import re
from typing import Any, List, Optional
from uuid import UUID

import httpx
from bs4 import BeautifulSoup
from dotenv import load_dotenv

from pipeline import SignalRecord, upsert_signals
from pipeline.http_client import (
    create_client,
    fetch_with_retry,
    scraper_api_get,
    serp_api_search,
)

load_dotenv()

# Planning portal URLs
_PLANNING_URLS = [
    "https://www.london.gov.uk/what-we-do/planning",
    "https://www.manchester.gov.uk/info/200074/planning",
    "https://www.birmingham.gov.uk/planning",
    "https://www.leeds.gov.uk/planning",
]

# Companies House SIC codes for property/development
_TARGET_SIC_CODES = ["41100", "41201", "68100", "68209"]

# Contracts Finder keywords
_CONTRACT_KEYWORDS = [
    "sustainable", "BREEAM", "green", "EPC", "net zero", "carbon",
    "environmental assessment", "sustainability",
]

# SerpAPI news queries
_GREEN_FINANCE_QUERIES = [
    "green bond UK property",
    "sustainability-linked loan real estate UK",
    "ESG certification commercial property UK",
    "net zero building UK developer",
]

# LinkedIn job queries
_LINKEDIN_JOB_QUERIES = [
    "Sustainability Manager property developer UK",
    "ESG Manager real estate UK",
    "Head of Sustainability construction UK",
    "BREEAM assessor in-house UK",
]


async def fetch_planning_portals(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Scrape UK planning portals for large applications."""
    signals: List[SignalRecord] = []

    for url in _PLANNING_URLS:
        try:
            html = await scraper_api_get(client, url)
            soup = BeautifulSoup(html, "html.parser")

            # Parse planning applications from the page.
            # Each portal has different HTML structure — extract what we can.
            # Look for application listings, tables, or structured data.
            for item in _extract_planning_items(soup, url):
                # Accept all planning items — size filtering is best-effort
                # since HTML extraction can't reliably get project_size_sqm
                size_sqm = item.get("project_size_sqm")
                if True:  # Include all; scorer handles signal quality
                    signals.append(SignalRecord(
                        country="UK",
                        source="planning",
                        signal_type="planning_application",
                        company_name=item.get("applicant", "Unknown"),
                        project_name=item.get("description", "")[:200],
                        project_size_sqm=size_sqm,
                        location=item.get("location", ""),
                        postcode=item.get("postcode", ""),
                        contact_name=item.get("agent", ""),
                        contact_title="Planning Agent" if item.get("agent") else None,
                        raw_data=item,
                        run_id=run_id,
                    ))
        except Exception as e:
            # Log but continue with other portals
            print(f"[signals_uk] Planning portal error ({url}): {e}")

    return signals


def _extract_planning_items(soup: BeautifulSoup, url: str) -> List[dict]:
    """Extract planning application data from HTML.

    This is necessarily fragile — each portal has different structure.
    Returns list of dicts with available fields.
    """
    items: List[dict] = []

    # Try common patterns: tables with application data
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        for row in rows[1:]:  # skip header
            cells = row.find_all(["td", "th"])
            if len(cells) >= 3:
                items.append({
                    "applicant": cells[0].get_text(strip=True) if len(cells) > 0 else "",
                    "description": cells[1].get_text(strip=True) if len(cells) > 1 else "",
                    "location": cells[2].get_text(strip=True) if len(cells) > 2 else "",
                    "planning_ref": cells[3].get_text(strip=True) if len(cells) > 3 else "",
                    "text": " ".join(c.get_text(strip=True) for c in cells),
                    "source_url": url,
                })

    # Try div-based listings
    for div in soup.find_all("div", class_=lambda c: c and "application" in str(c).lower()):
        text = div.get_text(strip=True)
        items.append({
            "description": text[:500],
            "text": text,
            "applicant": "",
            "source_url": url,
        })

    return items


async def fetch_companies_house(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Search Companies House for newly incorporated property/development companies."""
    signals: List[SignalRecord] = []
    api_key = os.environ.get("COMPANIES_HOUSE_API_KEY", "")

    if not api_key:
        print("[signals_uk] COMPANIES_HOUSE_API_KEY not set, skipping")
        return signals

    base_url = "https://api.company-information.service.gov.uk"

    for sic_code in _TARGET_SIC_CODES:
        try:
            resp = await fetch_with_retry(
                client, "GET",
                f"{base_url}/advanced-search/companies",
                api_name="companies_house",
                params={
                    "sic_codes": sic_code,
                    "incorporated_from": "2025-01-01",
                    "size": 50,
                },
                auth=httpx.BasicAuth(api_key, ""),
            )
            data = resp.json()

            for company in data.get("items", []):
                company_name = company.get("company_name", "")
                company_number = company.get("company_number", "")

                # Fetch full company profile for directors and charges
                profile: dict = {}
                try:
                    profile_resp = await fetch_with_retry(
                        client, "GET",
                        f"{base_url}/company/{company_number}",
                        api_name="companies_house",
                        auth=httpx.BasicAuth(api_key, ""),
                    )
                    profile = profile_resp.json()
                except Exception:
                    pass

                # Fetch officers
                officers: list = []
                try:
                    officers_resp = await fetch_with_retry(
                        client, "GET",
                        f"{base_url}/company/{company_number}/officers",
                        api_name="companies_house",
                        auth=httpx.BasicAuth(api_key, ""),
                    )
                    officers = officers_resp.json().get("items", [])
                except Exception:
                    pass

                address = profile.get("registered_office_address", {})
                postcode = address.get("postal_code", "")
                location = f"{address.get('locality', '')}, {address.get('region', '')}".strip(", ")

                raw_data = {
                    "company_number": company_number,
                    "sic_codes": company.get("sic_codes", [sic_code]),
                    "incorporation_date": company.get("date_of_creation", ""),
                    "directors": [
                        {"name": o.get("name", ""), "appointed_on": o.get("appointed_on", "")}
                        for o in officers[:5]
                    ],
                    "address": address,
                    "text": f"Newly incorporated {company_name} with SIC code {sic_code}",
                }

                director_name = officers[0].get("name", "") if officers else None

                signals.append(SignalRecord(
                    country="UK",
                    source="companies_house",
                    signal_type="new_incorporation",
                    company_name=company_name,
                    project_name=None,
                    location=location,
                    postcode=postcode,
                    contact_name=director_name,
                    contact_title="Director" if director_name else None,
                    raw_data=raw_data,
                    run_id=run_id,
                ))

        except Exception as e:
            print(f"[signals_uk] Companies House error (SIC {sic_code}): {e}")

    return signals


async def fetch_contracts_finder(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Search Contracts Finder for sustainability/construction tenders."""
    signals: List[SignalRecord] = []
    base_url = "https://www.contractsfinder.service.gov.uk/Published/Notices/OCDS/Search"

    for keyword in _CONTRACT_KEYWORDS:
        try:
            resp = await fetch_with_retry(
                client, "GET",
                base_url,
                api_name="default",
                params={"keyword": keyword, "size": 20},
            )
            data = resp.json()

            for release in data.get("releases", []):
                tender = release.get("tender", {})
                buyer = release.get("buyer", {})

                title = tender.get("title", "")
                value = tender.get("value", {}).get("amount", 0)
                buyer_name = buyer.get("name", "")

                if not buyer_name:
                    continue

                raw_data = {
                    "contract_title": title,
                    "buyer": buyer_name,
                    "contract_value": value,
                    "deadline": tender.get("tenderPeriod", {}).get("endDate", ""),
                    "cpv_codes": [
                        item.get("classification", {}).get("id", "")
                        for item in tender.get("items", [])
                    ],
                    "text": f"{title} {buyer_name}",
                    "keywords_matched": [keyword],
                }

                signals.append(SignalRecord(
                    country="UK",
                    source="contracts",
                    signal_type="public_tender",
                    company_name=buyer_name,
                    project_name=title[:200],
                    location="",
                    raw_data=raw_data,
                    run_id=run_id,
                ))

        except Exception as e:
            print(f"[signals_uk] Contracts Finder error ({keyword}): {e}")

    return signals


async def fetch_green_finance_news_uk(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Search Google News via SerpAPI for UK green finance announcements."""
    signals: List[SignalRecord] = []

    for query in _GREEN_FINANCE_QUERIES:
        try:
            results = await serp_api_search(client, query, search_type="google_news")

            for article in results.get("news_results", results.get("organic_results", []))[:5]:
                title = article.get("title", "")
                snippet = article.get("snippet", "")
                source_name = article.get("source", {})
                if isinstance(source_name, dict):
                    source_name = source_name.get("name", "")

                # Extract company name from title (first capitalized phrase)
                company = _extract_company_from_text(title)

                raw_data = {
                    "title": title,
                    "snippet": snippet,
                    "source_name": source_name,
                    "link": article.get("link", ""),
                    "text": f"{title} {snippet}",
                    "query": query,
                }

                if company:
                    signals.append(SignalRecord(
                        country="UK",
                        source="green_finance",
                        signal_type="news_mention",
                        company_name=company,
                        project_name=title[:200],
                        raw_data=raw_data,
                        run_id=run_id,
                    ))

        except Exception as e:
            print(f"[signals_uk] Green finance news error ({query}): {e}")

    return signals


async def fetch_linkedin_jobs_uk(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Scrape LinkedIn job postings for UK sustainability roles."""
    signals: List[SignalRecord] = []

    for query in _LINKEDIN_JOB_QUERIES:
        try:
            search_url = f"https://www.linkedin.com/jobs/search/?keywords={query}&location=United%20Kingdom"
            html = await scraper_api_get(client, search_url)
            soup = BeautifulSoup(html, "html.parser")

            for job_card in soup.find_all("div", class_=lambda c: c and "job-search-card" in str(c)):
                title_el = job_card.find(class_=lambda c: c and "title" in str(c))
                company_el = job_card.find(class_=lambda c: c and "company" in str(c))
                location_el = job_card.find(class_=lambda c: c and "location" in str(c))

                job_title = title_el.get_text(strip=True) if title_el else ""
                company = company_el.get_text(strip=True) if company_el else ""
                location = location_el.get_text(strip=True) if location_el else ""

                if not company:
                    continue

                raw_data = {
                    "job_title": job_title,
                    "company": company,
                    "location": location,
                    "text": f"{job_title} at {company}",
                    "query": query,
                }

                signals.append(SignalRecord(
                    country="UK",
                    source="linkedin",
                    signal_type="job_posting",
                    company_name=company,
                    project_name=job_title[:200],
                    location=location,
                    raw_data=raw_data,
                    run_id=run_id,
                ))

        except Exception as e:
            print(f"[signals_uk] LinkedIn jobs error ({query}): {e}")

    return signals


def _extract_company_from_text(text: str) -> str:
    """Best-effort company name extraction from news title."""
    # Common patterns: "CompanyName raises...", "CompanyName secures..."
    match = re.match(r'^([A-Z][A-Za-z\s&\.\-]+?)(?:\s+(?:raises|secures|announces|launches|commits))', text)
    if match:
        return match.group(1).strip()
    # Fallback: first few capitalized words
    words = text.split()
    company_words = []
    for w in words[:4]:
        if w[0:1].isupper() or w in ("&", "and"):
            company_words.append(w)
        else:
            break
    return " ".join(company_words) if company_words else text.split(",")[0][:50]


async def fetch_all_uk(run_id: Optional[UUID] = None) -> List[SignalRecord]:
    """Run all 5 UK signal sources concurrently."""
    async with create_client() as client:
        results = await asyncio.gather(
            fetch_planning_portals(client, run_id),
            fetch_companies_house(client, run_id),
            fetch_contracts_finder(client, run_id),
            fetch_green_finance_news_uk(client, run_id),
            fetch_linkedin_jobs_uk(client, run_id),
            return_exceptions=True,
        )

    signals: List[SignalRecord] = []
    source_names = ["planning", "companies_house", "contracts", "green_finance", "linkedin"]
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            print(f"[signals_uk] {source_names[i]} failed: {result}")
        else:
            signals.extend(result)

    return signals
