"""USA signal ingestion — 5 sources.

1. Building Permits (Census Bureau + city portals)
2. SEC EDGAR ESG filings
3. LEED Project Database (usgbc.org)
4. Green Finance/ESG News (SerpAPI)
5. LinkedIn Jobs USA (ScraperAPI)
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

# City permit portal URLs
_CITY_PERMIT_URLS = {
    "NYC": "https://a810-bisweb.nyc.gov/bisweb/bispi00.jsp",
    "LA": "https://www.ladbsservices2.lacity.org/OnlineServices/",
    "Chicago": "https://webapps1.chicago.gov/buildingrecords/",
    "Houston": "https://www.houstonpermittingcenter.org/",
    "Atlanta": "https://aca-prod.accela.com/ATLANTA_GA/",
}

# SEC EDGAR search terms
_EDGAR_QUERIES = [
    '"sustainability certification" "real estate"',
    '"LEED" "green building"',
    '"BREEAM" OR "green building certification"',
    '"ESG" "real estate investment"',
]

# SerpAPI news queries
_GREEN_FINANCE_QUERIES = [
    "green bond commercial real estate USA",
    "sustainability-linked loan industrial property USA",
    "ESG certification requirement REIT",
    "net zero building permit commercial USA",
]

# LinkedIn job queries
_LINKEDIN_JOB_QUERIES = [
    "Sustainability Director real estate USA",
    "ESG Manager property developer USA",
    "green building certification manager USA",
]

SQFT_TO_SQM = 1 / 10.764


async def fetch_building_permits(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Fetch building permits from Census Bureau and city portals."""
    signals: List[SignalRecord] = []

    # Census Bureau Building Permits Survey
    try:
        resp = await fetch_with_retry(
            client, "GET",
            "https://api.census.gov/data/2024/cbp",
            api_name="default",
            params={
                "get": "PERMITS,BLDGS,UNITS",
                "for": "state:*",
            },
        )
        # Census data is aggregate — less useful for individual leads
        # City portals provide better per-project data
    except Exception as e:
        print(f"[signals_usa] Census Bureau error: {e}")

    # Scrape city permit portals
    for city, url in _CITY_PERMIT_URLS.items():
        try:
            html = await scraper_api_get(client, url)
            soup = BeautifulSoup(html, "html.parser")

            for item in _extract_permit_items(soup, city):
                value = item.get("permit_value", 0)
                if value and value >= 5_000_000:
                    sqft = item.get("sqft", 0)
                    sqm = round(sqft * SQFT_TO_SQM, 1) if sqft else None

                    signals.append(SignalRecord(
                        country="USA",
                        source="permits",
                        signal_type="building_permit",
                        company_name=item.get("permit_holder", "Unknown"),
                        project_name=item.get("description", "")[:200],
                        project_size_sqm=sqm,
                        location=f"{city}, {item.get('state', '')}",
                        state=item.get("state", ""),
                        raw_data={**item, "city": city},
                        run_id=run_id,
                    ))
        except Exception as e:
            print(f"[signals_usa] Permit portal error ({city}): {e}")

    return signals


def _extract_permit_items(soup: BeautifulSoup, city: str) -> List[dict]:
    """Extract permit data from city portal HTML."""
    items: List[dict] = []

    # Generic table extraction — each city will need tuning
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        for row in rows[1:]:
            cells = row.find_all(["td", "th"])
            if len(cells) >= 3:
                items.append({
                    "permit_holder": cells[0].get_text(strip=True),
                    "description": cells[1].get_text(strip=True) if len(cells) > 1 else "",
                    "text": " ".join(c.get_text(strip=True) for c in cells),
                })

    return items


async def fetch_sec_edgar(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Search SEC EDGAR for ESG-related 10-K/10-Q filings."""
    signals: List[SignalRecord] = []

    for query in _EDGAR_QUERIES:
        try:
            resp = await fetch_with_retry(
                client, "GET",
                "https://efts.sec.gov/LATEST/search-index",
                api_name="sec_edgar",
                params={
                    "q": query,
                    "dateRange": "custom",
                    "startdt": "2025-01-01",
                    "forms": "10-K,10-Q",
                },
                headers={"User-Agent": "BRE-GTM-Engine research@bregroup.com"},
            )
            data = resp.json()

            for hit in data.get("hits", {}).get("hits", []):
                source = hit.get("_source", {})
                company = source.get("display_names", [""])[0] if source.get("display_names") else source.get("entity_name", "")
                cik = source.get("file_num", "")

                if not company:
                    continue

                raw_data = {
                    "cik": cik,
                    "ticker": source.get("ticker", ""),
                    "filing_type": source.get("form_type", ""),
                    "filing_date": source.get("file_date", ""),
                    "text": source.get("display_names", [""])[0] + " " + query,
                    "excerpt": str(hit.get("highlight", {}).get("text", ""))[:500],
                }

                signals.append(SignalRecord(
                    country="USA",
                    source="sec_edgar",
                    signal_type="esg_filing",
                    company_name=company,
                    raw_data=raw_data,
                    run_id=run_id,
                ))

        except Exception as e:
            print(f"[signals_usa] SEC EDGAR error ({query}): {e}")

    return signals


async def fetch_leed_database(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Scrape LEED project database from usgbc.org."""
    signals: List[SignalRecord] = []

    try:
        html = await scraper_api_get(client, "https://www.usgbc.org/projects")
        soup = BeautifulSoup(html, "html.parser")

        for item in soup.find_all("div", class_=lambda c: c and "project" in str(c).lower()):
            name_el = item.find(class_=lambda c: c and "name" in str(c).lower())
            owner_el = item.find(class_=lambda c: c and "owner" in str(c).lower())
            location_el = item.find(class_=lambda c: c and "location" in str(c).lower())
            level_el = item.find(class_=lambda c: c and "level" in str(c).lower())

            project_name = name_el.get_text(strip=True) if name_el else ""
            owner = owner_el.get_text(strip=True) if owner_el else ""
            location = location_el.get_text(strip=True) if location_el else ""
            level = level_el.get_text(strip=True) if level_el else ""

            if not owner:
                continue

            # Extract state from location
            state = ""
            if location:
                parts = location.split(",")
                if len(parts) >= 2:
                    state = parts[-1].strip()[:2]

            raw_data = {
                "project_name": project_name,
                "owner": owner,
                "location": location,
                "leed_level": level,
                "text": f"LEED {level} {project_name} by {owner}",
            }

            signals.append(SignalRecord(
                country="USA",
                source="leed",
                signal_type="leed_registration",
                company_name=owner,
                project_name=project_name[:200],
                location=location,
                state=state,
                raw_data=raw_data,
                run_id=run_id,
            ))

    except Exception as e:
        print(f"[signals_usa] LEED database error: {e}")

    return signals


async def fetch_green_finance_news_usa(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Search Google News for USA green finance announcements."""
    signals: List[SignalRecord] = []

    for query in _GREEN_FINANCE_QUERIES:
        try:
            results = await serp_api_search(client, query, search_type="google_news")

            for article in results.get("news_results", results.get("organic_results", []))[:5]:
                title = article.get("title", "")
                snippet = article.get("snippet", "")

                company = _extract_company_from_text(title)

                raw_data = {
                    "title": title,
                    "snippet": snippet,
                    "link": article.get("link", ""),
                    "text": f"{title} {snippet}",
                    "query": query,
                }

                if company:
                    signals.append(SignalRecord(
                        country="USA",
                        source="green_finance",
                        signal_type="news_mention",
                        company_name=company,
                        project_name=title[:200],
                        raw_data=raw_data,
                        run_id=run_id,
                    ))

        except Exception as e:
            print(f"[signals_usa] Green finance news error ({query}): {e}")

    return signals


async def fetch_linkedin_jobs_usa(
    client: httpx.AsyncClient,
    run_id: Optional[UUID] = None,
) -> List[SignalRecord]:
    """Scrape LinkedIn job postings for USA sustainability roles."""
    signals: List[SignalRecord] = []

    for query in _LINKEDIN_JOB_QUERIES:
        try:
            search_url = f"https://www.linkedin.com/jobs/search/?keywords={query}&location=United%20States"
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

                # Extract state
                state = ""
                if location:
                    parts = location.split(",")
                    if len(parts) >= 2:
                        state = parts[-1].strip()[:2]

                raw_data = {
                    "job_title": job_title,
                    "company": company,
                    "location": location,
                    "text": f"{job_title} at {company}",
                    "query": query,
                }

                signals.append(SignalRecord(
                    country="USA",
                    source="linkedin",
                    signal_type="job_posting",
                    company_name=company,
                    project_name=job_title[:200],
                    location=location,
                    state=state,
                    raw_data=raw_data,
                    run_id=run_id,
                ))

        except Exception as e:
            print(f"[signals_usa] LinkedIn jobs error ({query}): {e}")

    return signals


def _extract_company_from_text(text: str) -> str:
    """Best-effort company name extraction from news title."""
    match = re.match(r'^([A-Z][A-Za-z\s&\.\-]+?)(?:\s+(?:raises|secures|announces|launches|commits))', text)
    if match:
        return match.group(1).strip()
    words = text.split()
    company_words = []
    for w in words[:4]:
        if w[0:1].isupper() or w in ("&", "and"):
            company_words.append(w)
        else:
            break
    return " ".join(company_words) if company_words else text.split(",")[0][:50]


async def fetch_all_usa(run_id: Optional[UUID] = None) -> List[SignalRecord]:
    """Run all 5 USA signal sources concurrently."""
    async with create_client() as client:
        results = await asyncio.gather(
            fetch_building_permits(client, run_id),
            fetch_sec_edgar(client, run_id),
            fetch_leed_database(client, run_id),
            fetch_green_finance_news_usa(client, run_id),
            fetch_linkedin_jobs_usa(client, run_id),
            return_exceptions=True,
        )

    signals: List[SignalRecord] = []
    source_names = ["permits", "sec_edgar", "leed", "green_finance", "linkedin"]
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            print(f"[signals_usa] {source_names[i]} failed: {result}")
        else:
            signals.extend(result)

    return signals
