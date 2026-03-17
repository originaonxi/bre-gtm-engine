"""Shared async HTTP client with retry, rate limiting, and API wrappers."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import httpx
from dotenv import load_dotenv

load_dotenv()

# Rate limit semaphores
_scraper_api_sem = asyncio.Semaphore(5)
_serp_api_sem = asyncio.Semaphore(1)
_companies_house_sem = asyncio.Semaphore(10)
_sec_edgar_sem = asyncio.Semaphore(10)
_apollo_sem = asyncio.Semaphore(5)
_default_sem = asyncio.Semaphore(5)

# Minimum spacing between requests (seconds)
_SPACING = {
    "scraper_api": 0.1,
    "serp_api": 1.0,
    "companies_house": 0.5,
    "sec_edgar": 0.1,
    "apollo": 0.2,
    "default": 0.5,
}

_last_request_time: dict[str, float] = {}


async def _wait_spacing(api_name: str) -> None:
    """Enforce minimum spacing between requests for an API."""
    spacing = _SPACING.get(api_name, _SPACING["default"])
    last = _last_request_time.get(api_name, 0.0)
    elapsed = time.monotonic() - last
    if elapsed < spacing:
        await asyncio.sleep(spacing - elapsed)
    _last_request_time[api_name] = time.monotonic()


def _get_semaphore(api_name: str) -> asyncio.Semaphore:
    sems = {
        "scraper_api": _scraper_api_sem,
        "serp_api": _serp_api_sem,
        "companies_house": _companies_house_sem,
        "sec_edgar": _sec_edgar_sem,
        "apollo": _apollo_sem,
    }
    return sems.get(api_name, _default_sem)


async def fetch_with_retry(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    api_name: str = "default",
    max_retries: int = 3,
    **kwargs: Any,
) -> httpx.Response:
    """HTTP request with exponential backoff retry and rate limiting."""
    sem = _get_semaphore(api_name)
    delays = [1.0, 2.0, 4.0]

    for attempt in range(max_retries):
        async with sem:
            await _wait_spacing(api_name)
            try:
                response = await client.request(method, url, **kwargs)
                response.raise_for_status()
                return response
            except (httpx.HTTPStatusError, httpx.TransportError) as e:
                if attempt == max_retries - 1:
                    raise
                delay = delays[attempt] if attempt < len(delays) else delays[-1]
                await asyncio.sleep(delay)

    raise RuntimeError("Unreachable")


async def scraper_api_get(
    client: httpx.AsyncClient,
    target_url: str,
    render_js: bool = True,
) -> str:
    """Fetch a URL via ScraperAPI, returns HTML string."""
    api_key = os.environ["SCRAPER_API_KEY"]
    params = {
        "api_key": api_key,
        "url": target_url,
        "render": "true" if render_js else "false",
    }
    resp = await fetch_with_retry(
        client, "GET", "https://api.scraperapi.com", api_name="scraper_api", params=params,
        timeout=60.0,
    )
    return resp.text


async def serp_api_search(
    client: httpx.AsyncClient,
    query: str,
    search_type: str = "google_news",
    **extra_params: Any,
) -> dict[str, Any]:
    """Search via SerpAPI, returns JSON result."""
    api_key = os.environ["SERP_API_KEY"]
    params = {
        "api_key": api_key,
        "q": query,
        "engine": search_type if search_type != "google_news" else "google",
        "tbm": "nws" if search_type == "google_news" else None,
        **extra_params,
    }
    params = {k: v for k, v in params.items() if v is not None}
    resp = await fetch_with_retry(
        client, "GET", "https://serpapi.com/search", api_name="serp_api", params=params,
    )
    return resp.json()


def create_client(timeout: float = 30.0) -> httpx.AsyncClient:
    """Create a shared httpx.AsyncClient."""
    return httpx.AsyncClient(
        timeout=httpx.Timeout(timeout),
        follow_redirects=True,
        headers={"User-Agent": "BRE-GTM-Engine/1.0"},
    )
