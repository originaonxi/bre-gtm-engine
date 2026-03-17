# BRE GTM Engine Implementation Plan

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a production-grade B2B GTM intelligence engine for BRE Group that scrapes 10 signal sources (UK+USA), enriches leads, scores intent, matches to 7 buyer personas, generates personalized outreach via Claude API, and queues for manual delivery.

**Architecture:** Modular async Python pipeline with shared PostgreSQL state. Each stage (signals → scoring → enrichment → re-scoring → persona matching → outreach → delivery) is independently runnable via CLI. Two-pass scoring resolves the enrichment/scoring dependency.

**Tech Stack:** Python 3.11+, asyncpg, httpx, anthropic, beautifulsoup4, rich, python-dotenv, Docker Compose (PostgreSQL 16), pytest

**Spec:** `docs/superpowers/specs/2026-03-17-bre-gtm-engine-design.md`

---

## File Map

| File | Responsibility |
|------|---------------|
| `docker-compose.yml` | PostgreSQL 16 container |
| `requirements.txt` | All Python dependencies |
| `.env.example` | Documented env vars template |
| `database/schema.sql` | Full schema: 8 tables, indexes, triggers, 7 persona seeds |
| `database/connection.py` | asyncpg pool (min=5, max=20), get/release helpers |
| `pipeline/__init__.py` | Package init, shared dataclasses (`SignalRecord`, `LeadRecord`), shared `upsert_signals()` |
| `pipeline/http_client.py` | Shared async httpx client with retry, ScraperAPI wrapper, SerpAPI wrapper, rate limit semaphores |
| `pipeline/signals_uk.py` | 5 UK source functions + `fetch_all_uk()` entry point |
| `pipeline/signals_usa.py` | 5 USA source functions + `fetch_all_usa()` entry point |
| `pipeline/scorer.py` | Two-pass scoring: `score_pre_enrichment()`, `score_post_enrichment()`, weight loading |
| `pipeline/enrichment.py` | Apollo, Companies House, LinkedIn, BREEAM assessor enrichment + merge logic |
| `pipeline/persona_matcher.py` | 7 persona match functions + `match_persona()` dispatcher |
| `pipeline/outreach_generator.py` | Claude API outreach generation with model routing, validation |
| `pipeline/delivery.py` | Delivery queue builder, timezone resolution, suppression check |
| `pipeline/feedback_loop.py` | Metrics aggregation, weight recalibration, report generation |
| `compliance/gdpr.py` | GDPR: LIA generator, opt-out, retention, SAR, privacy footer |
| `compliance/canspam.py` | CAN-SPAM: email validator, opt-out footer, subject check |
| `compliance/legitimate_interest_assessment.md` | Pre-filled LIA for BRE Group |
| `agent.py` | CLI orchestrator with argparse, Rich dashboard, dry-run mode |
| `tests/conftest.py` | Shared fixtures, DB setup/teardown, mock HTTP helpers |
| `tests/fixtures/synthetic_signals.json` | 5 realistic synthetic signal fixtures |
| `tests/test_scorer.py` | Scoring dimension tests, two-pass logic, weight integration |
| `tests/test_persona_matcher.py` | 7 persona tests + edge cases |
| `tests/test_compliance.py` | GDPR + CAN-SPAM tests |
| `tests/test_enrichment.py` | Enrichment merge logic with mocked HTTP |
| `tests/test_outreach.py` | Outreach validation tests |
| `tests/test_delivery.py` | Delivery queue, timezone, suppression tests |
| `tests/test_dry_run.py` | Full pipeline integration test |
| `ARCHITECTURE.md` | System design document |
| `README.md` | Project documentation |

---

## Task 1: Project Scaffolding & Database

**Files:**
- Create: `docker-compose.yml`
- Create: `requirements.txt`
- Create: `.env.example`
- Create: `database/schema.sql`
- Create: `database/__init__.py`
- Create: `database/connection.py`
- Create: `pipeline/__init__.py`
- Create: `tests/__init__.py`
- Create: `tests/conftest.py`
- Create: `compliance/__init__.py`

- [ ] **Step 1: Create docker-compose.yml**

```yaml
version: "3.8"
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: bre_gtm
      POSTGRES_USER: bre
      POSTGRES_PASSWORD: bre_local_dev
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
      - ./database/schema.sql:/docker-entrypoint-initdb.d/01-schema.sql

volumes:
  pgdata:
```

- [ ] **Step 2: Create requirements.txt**

```
asyncpg>=0.29.0
httpx>=0.27.0
anthropic>=0.40.0
beautifulsoup4>=4.12.0
python-dotenv>=1.0.0
rich>=13.0.0
numpy>=1.26.0
pytest>=8.0.0
pytest-asyncio>=0.23.0
```

- [ ] **Step 3: Create .env.example**

```
# Database
DATABASE_URL=postgresql://bre:bre_local_dev@localhost:5432/bre_gtm

# API Keys
SERP_API_KEY=your_serpapi_key
SCRAPER_API_KEY=your_scraperapi_key
APOLLO_API_KEY=your_apollo_key
ANTHROPIC_API_KEY=your_anthropic_key
COMPANIES_HOUSE_API_KEY=your_companies_house_key

# Optional: SendGrid for future email delivery
SENDGRID_API_KEY=your_sendgrid_key

# CAN-SPAM physical address (required for USA outreach)
CANSPAM_PHYSICAL_ADDRESS="BRE Group, Bucknalls Lane, Watford, Hertfordshire, WD25 9XX, United Kingdom"
```

- [ ] **Step 4: Create database/schema.sql**

Full schema with all 8 tables, enums, indexes, updated_at triggers, and 7 persona seeds. Key elements:

```sql
-- Enums
CREATE TYPE country_enum AS ENUM ('UK', 'USA');
CREATE TYPE signal_source_enum AS ENUM (
    'planning', 'companies_house', 'contracts', 'green_finance', 'linkedin',
    'permits', 'sec_edgar', 'leed'
);
CREATE TYPE breeam_status_enum AS ENUM ('assessor', 'registered', 'certified', 'none');
CREATE TYPE leed_status_enum AS ENUM ('registered', 'certified', 'none');
CREATE TYPE delivery_channel_enum AS ENUM ('email', 'linkedin_connect', 'linkedin_inmail');
CREATE TYPE delivery_status_enum AS ENUM ('queued', 'sent', 'delivered', 'bounced', 'replied');
CREATE TYPE compliance_basis_enum AS ENUM ('legitimate_interest', 'consent');
CREATE TYPE suppression_reason_enum AS ENUM ('existing_customer', 'opt_out', 'gdpr_deletion');

-- signals table
CREATE TABLE signals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    country country_enum NOT NULL,
    source signal_source_enum NOT NULL,
    signal_type TEXT,
    company_name TEXT NOT NULL,
    project_name TEXT,
    project_size_sqm NUMERIC,
    location TEXT,
    postcode TEXT,
    state TEXT,
    contact_name TEXT,
    contact_title TEXT,
    pre_enrichment_score INTEGER,
    intent_score INTEGER,
    raw_data JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    enriched BOOLEAN NOT NULL DEFAULT FALSE,
    run_id UUID,
    UNIQUE(source, company_name, project_name)
);

CREATE INDEX idx_signals_country ON signals(country);
CREATE INDEX idx_signals_source ON signals(source);
CREATE INDEX idx_signals_company ON signals(company_name);
CREATE INDEX idx_signals_intent ON signals(intent_score);
CREATE INDEX idx_signals_created ON signals(created_at);
CREATE INDEX idx_signals_processed ON signals(processed);
CREATE INDEX idx_signals_enriched ON signals(enriched);

-- personas table (before leads, for FK)
CREATE TABLE personas (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    signals_keywords TEXT[] NOT NULL,
    pain_points TEXT[] NOT NULL,
    bre_product_fit TEXT NOT NULL,
    message_angle TEXT NOT NULL,
    statistics JSONB NOT NULL DEFAULT '{}'
);

-- leads table
CREATE TABLE leads (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    signal_id UUID REFERENCES signals(id),
    company_name TEXT NOT NULL,
    company_size TEXT,
    company_revenue_est TEXT,
    contact_name TEXT,
    contact_title TEXT,
    contact_email TEXT,
    contact_linkedin TEXT,
    contact_phone TEXT,
    location TEXT,
    country country_enum,
    breeam_status breeam_status_enum DEFAULT 'none',
    leed_status leed_status_enum DEFAULT 'none',
    project_details JSONB NOT NULL DEFAULT '{}',
    intent_score INTEGER,
    enrichment_score INTEGER,
    tier INTEGER,
    persona_id INTEGER REFERENCES personas(id),
    persona_confidence REAL,
    bre_product_fit TEXT[],
    run_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_leads_signal_id ON leads(signal_id);
CREATE INDEX idx_leads_intent ON leads(intent_score);
CREATE INDEX idx_leads_tier ON leads(tier);
CREATE INDEX idx_leads_persona ON leads(persona_id);
CREATE INDEX idx_leads_country ON leads(country);

-- outreach table
CREATE TABLE outreach (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    lead_id UUID REFERENCES leads(id),
    persona_id INTEGER REFERENCES personas(id),
    model_used TEXT,
    email_subject TEXT,
    email_touch_1 TEXT,
    email_touch_2 TEXT,
    email_touch_3 TEXT,
    linkedin_connect TEXT,
    linkedin_inmail TEXT,
    generated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ,
    opened_at TIMESTAMPTZ,
    replied_at TIMESTAMPTZ,
    meeting_booked_at TIMESTAMPTZ
);

-- delivery_queue table
CREATE TABLE delivery_queue (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    lead_id UUID REFERENCES leads(id),
    outreach_id UUID REFERENCES outreach(id),
    channel delivery_channel_enum NOT NULL,
    subject TEXT,
    message TEXT NOT NULL,
    scheduled_at TIMESTAMPTZ,
    timezone TEXT,
    status delivery_status_enum NOT NULL DEFAULT 'queued',
    priority INTEGER NOT NULL DEFAULT 4,
    compliance_basis compliance_basis_enum,
    country country_enum
);

-- performance_metrics table
CREATE TABLE performance_metrics (
    id SERIAL PRIMARY KEY,
    metric_type TEXT NOT NULL,
    dimension TEXT NOT NULL,
    value NUMERIC NOT NULL,
    sample_size INTEGER,
    period_start TIMESTAMPTZ,
    period_end TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- suppression_list table
CREATE TABLE suppression_list (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT UNIQUE NOT NULL,
    company_name TEXT,
    reason suppression_reason_enum NOT NULL,
    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    added_by TEXT
);

-- updated_at trigger function
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_signals_updated_at BEFORE UPDATE ON signals
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();
CREATE TRIGGER trg_leads_updated_at BEFORE UPDATE ON leads
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- Seed 7 personas
INSERT INTO personas (id, name, description, signals_keywords, pain_points, bre_product_fit, message_angle, statistics) VALUES
(1, 'The Green Finance Borrower',
 'Raised sustainability-linked loan or green bond with ESG covenant in financing',
 ARRAY['green bond', 'sustainability-linked loan', 'ESG covenant', 'green finance', 'sustainable finance', 'green mortgage'],
 ARRAY['Must certify to comply with loan covenants or face margin step-up', 'Investors demanding proof of ESG credentials'],
 'breeam_new',
 'BREEAM as fastest path to certification satisfying major green finance frameworks',
 '{"rental_premium": "3-12%", "sale_premium": "8-10%", "global_buildings": "600,000+"}'::jsonb),
(2, 'The Planning Permission Pursuer',
 'Active planning application where LPA requires sustainability credentials',
 ARRAY['planning application', 'planning permission', 'local planning authority', 'LPA', 'planning condition', 'sustainability assessment'],
 ARRAY['Local authority requiring BREEAM as planning condition', 'Planning approval delayed without certification'],
 'breeam_new',
 'BREEAM is the only certification most UK LPAs accept as planning condition',
 '{"lpa_mandate_rate": "majority of major UK LPAs", "planning_approval_boost": "significant"}'::jsonb),
(3, 'The ESG Report Builder',
 'Published ESG/sustainability report with net zero commitment or TCFD disclosure',
 ARRAY['ESG report', 'sustainability report', 'net zero', 'TCFD', 'carbon disclosure', 'GRESB', 'sustainability index'],
 ARRAY['Needs third-party verified data for ESG reporting', 'Investors demanding credible certification not self-reported'],
 'breeam_inuse',
 'BREEAM provides independent verification recognized by GRESB, UNPRI, EU Taxonomy',
 '{"gresb_recognition": true, "unpri_recognition": true, "eu_taxonomy_aligned": true}'::jsonb),
(4, 'The LEED Switcher',
 'Currently LEED certified/registered, expanding to UK/EU market or frustrated with LEED process',
 ARRAY['LEED', 'LEED certified', 'LEED registered', 'green building certification', 'dual certification', 'USGBC'],
 ARRAY['LEED not recognized in UK planning', 'Needs UK-compatible certification for EU market access'],
 'breeam_new',
 'BREEAM global recognition, mandatory for many UK/EU planning applications',
 '{"global_buildings": "600,000+", "countries": "90+", "north_america_growth": "90%+ YoY"}'::jsonb),
(5, 'The Asset Value Maximizer',
 'Real estate fund or REIT with portfolio of commercial assets looking to enhance value',
 ARRAY['REIT', 'real estate fund', 'portfolio', 'asset value', 'refinance', 'commercial property', 'investment fund'],
 ARRAY['Uncertified assets trading at discount vs certified', 'Need to demonstrate ESG for investor reporting'],
 'breeam_inuse',
 'ROI case: certification cost vs asset value uplift (3-12% rental premium, 8-10% sale premium)',
 '{"rental_premium": "3-12%", "sale_premium": "8-10%", "roi_typical": "10-20x certification cost"}'::jsonb),
(6, 'The Public Sector Complier',
 'Government body, housing association, or NHS trust with mandatory BREEAM requirements',
 ARRAY['government', 'public sector', 'NHS', 'housing association', 'council', 'Homes England', 'HM Treasury', 'Green Book'],
 ARRAY['Government mandates BREEAM for public buildings', 'Compliance is not optional for public sector projects'],
 'academy',
 'BREEAM mandated for >£2M public sector projects UK — compliance pathway + training',
 '{"public_sector_mandate": ">£2M projects", "hm_treasury": "Green Book requirement", "nhs_mandate": true}'::jsonb),
(7, 'The Industrial ESG Pioneer',
 'Industrial/logistics developer in USA with ESG-conscious tenants demanding sustainability',
 ARRAY['industrial', 'logistics', 'warehouse', 'distribution centre', 'distribution center', '3PL', 'triple-net lease', 'industrial ESG'],
 ARRAY['Tenants demanding sustainability credentials in leases', 'Competitive pressure from certified industrial peers'],
 'breeam_new',
 'BREEAM USA fastest-growing certification in US industrial — tenant demand driver',
 '{"north_america_growth": "90%+ YoY", "tenant_demand": "Amazon, DHL, major 3PLs", "sector": "fastest-growing"}'::jsonb);
```

- [ ] **Step 5: Create database/connection.py**

```python
"""Async PostgreSQL connection pool using asyncpg."""

import os
import asyncpg
from dotenv import load_dotenv

load_dotenv()

_pool: asyncpg.Pool | None = None


async def get_pool() -> asyncpg.Pool:
    """Get or create the connection pool (min=5, max=20)."""
    global _pool
    if _pool is None:
        _pool = await asyncpg.create_pool(
            os.environ["DATABASE_URL"],
            min_size=5,
            max_size=20,
        )
    return _pool


async def close_pool() -> None:
    """Close the connection pool."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
```

- [ ] **Step 6: Create pipeline/__init__.py with shared dataclasses**

```python
"""BRE GTM Engine pipeline — shared types."""

from dataclasses import dataclass, field
from typing import Any
from uuid import UUID, uuid4


@dataclass
class SignalRecord:
    """A raw signal from any source."""
    country: str  # 'UK' or 'USA'
    source: str
    signal_type: str
    company_name: str
    project_name: str | None = None
    project_size_sqm: float | None = None
    location: str | None = None
    postcode: str | None = None
    state: str | None = None
    contact_name: str | None = None
    contact_title: str | None = None
    raw_data: dict[str, Any] = field(default_factory=dict)
    run_id: UUID | None = None


@dataclass
class LeadRecord:
    """An enriched lead ready for persona matching and outreach."""
    signal_id: UUID
    company_name: str
    country: str
    company_size: str | None = None
    company_revenue_est: str | None = None
    contact_name: str | None = None
    contact_title: str | None = None
    contact_email: str | None = None
    contact_linkedin: str | None = None
    contact_phone: str | None = None
    location: str | None = None
    breeam_status: str = "none"
    leed_status: str = "none"
    project_details: dict[str, Any] = field(default_factory=dict)
    enrichment_score: int = 0
    run_id: UUID | None = None


async def upsert_signals(pool, signals: list[SignalRecord]) -> int:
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
```

- [ ] **Step 7: Create empty package inits and test conftest**

Create `database/__init__.py`, `tests/__init__.py`, `compliance/__init__.py` as empty files.

Create `tests/conftest.py`:

```python
"""Shared test fixtures."""

import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

TEST_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql://bre:bre_local_dev@localhost:5432/bre_gtm_test",
)


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def db_pool():
    """Create a test database pool. Requires bre_gtm_test DB to exist."""
    pool = await asyncpg.create_pool(TEST_DB_URL, min_size=2, max_size=5)
    # Apply schema
    schema_path = Path(__file__).parent.parent / "database" / "schema.sql"
    schema_sql = schema_path.read_text()
    async with pool.acquire() as conn:
        await conn.execute(schema_sql)
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def db_conn(db_pool):
    """Get a connection wrapped in a transaction that rolls back after test."""
    conn = await db_pool.acquire()
    tx = conn.transaction()
    await tx.start()
    yield conn
    await tx.rollback()
    await db_pool.release(conn)


@pytest.fixture
def synthetic_signals():
    """Load synthetic signal fixtures."""
    fixtures_path = Path(__file__).parent / "fixtures" / "synthetic_signals.json"
    return json.loads(fixtures_path.read_text())


@pytest.fixture
def run_id():
    return uuid4()
```

- [ ] **Step 8: Create results/ directory**

```bash
mkdir -p results
touch results/.gitkeep
```

- [ ] **Step 9: Start Docker and verify schema**

```bash
docker-compose up -d
# Wait for postgres to be ready
sleep 3
docker-compose exec postgres psql -U bre -d bre_gtm -c "\dt"
# Should show all 8 tables
docker-compose exec postgres psql -U bre -d bre_gtm -c "SELECT id, name FROM personas ORDER BY id"
# Should show 7 personas
```

- [ ] **Step 10: Create test database**

```bash
docker-compose exec postgres psql -U bre -d postgres -c "CREATE DATABASE bre_gtm_test OWNER bre"
docker-compose exec postgres psql -U bre -d bre_gtm_test -f /docker-entrypoint-initdb.d/01-schema.sql
```

- [ ] **Step 11: Commit**

```bash
git init
echo -e "venv/\n.env\n__pycache__/\n*.pyc\nresults/*.json\n!results/.gitkeep" > .gitignore
git add docker-compose.yml requirements.txt .env.example .gitignore \
  database/schema.sql database/__init__.py database/connection.py \
  pipeline/__init__.py tests/__init__.py tests/conftest.py \
  compliance/__init__.py results/.gitkeep
git commit -m "feat: project scaffolding with PostgreSQL schema, 7 personas, and connection pool"
```

---

## Task 2: HTTP Client & Rate Limiting Infrastructure

**Files:**
- Create: `pipeline/http_client.py`

- [ ] **Step 1: Create pipeline/http_client.py**

```python
"""Shared async HTTP client with retry, rate limiting, and API wrappers."""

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
_companies_house_sem = asyncio.Semaphore(10)  # 600/5min ≈ 2/sec, 10 concurrent is safe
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
    """HTTP request with exponential backoff retry and rate limiting.

    Args:
        client: httpx.AsyncClient instance.
        method: HTTP method (GET, POST, etc.).
        url: Request URL.
        api_name: Rate limiter key.
        max_retries: Number of retry attempts.
        **kwargs: Passed to client.request().

    Returns:
        httpx.Response on success.

    Raises:
        httpx.HTTPStatusError: After all retries exhausted.
    """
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

    raise RuntimeError("Unreachable")  # pragma: no cover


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
```

- [ ] **Step 2: Commit**

```bash
git add pipeline/http_client.py
git commit -m "feat: async HTTP client with retry, rate limiting, ScraperAPI and SerpAPI wrappers"
```

---

## Task 3: Intent Scorer (Pass 1 + Pass 2)

**Files:**
- Create: `pipeline/scorer.py`
- Create: `tests/test_scorer.py`

- [ ] **Step 1: Write failing tests for all 5 scoring dimensions**

```python
"""Tests for intent scoring — all 5 dimensions and two-pass logic."""

import pytest
from pipeline.scorer import (
    score_project_signal_strength,
    score_esg_mandate,
    score_competitor_awareness,
    score_decision_maker_reachability,
    score_project_scale,
    score_pre_enrichment,
    score_post_enrichment,
    compute_tier,
    load_scoring_weights,
    DEFAULT_WEIGHTS,
)


class TestProjectSignalStrength:
    def test_large_planning_application(self):
        signal = {"source": "planning", "raw_data": {"project_size_sqm": 6000}}
        assert score_project_signal_strength(signal) == 20

    def test_medium_planning_application(self):
        signal = {"source": "planning", "raw_data": {"project_size_sqm": 2000}}
        assert score_project_signal_strength(signal) == 15

    def test_large_building_permit(self):
        signal = {"source": "permits", "raw_data": {"permit_value": 6000000}}
        assert score_project_signal_strength(signal) == 18

    def test_new_company_incorporation(self):
        signal = {"source": "companies_house", "raw_data": {"sic_codes": ["41100"]}}
        assert score_project_signal_strength(signal) == 12

    def test_linkedin_job_posting(self):
        signal = {"source": "linkedin", "raw_data": {"job_title": "Sustainability Manager"}}
        assert score_project_signal_strength(signal) == 10

    def test_esg_news_mention(self):
        signal = {"source": "green_finance", "raw_data": {}}
        assert score_project_signal_strength(signal) == 5


class TestESGMandate:
    def test_green_finance_raised(self):
        raw = {"text": "company raised a green bond for property development"}
        assert score_esg_mandate(raw) == 20

    def test_net_zero_commitment(self):
        raw = {"text": "committed to net zero by 2030"}
        assert score_esg_mandate(raw) == 18

    def test_esg_report_published(self):
        raw = {"text": "published annual ESG report"}
        assert score_esg_mandate(raw) == 10

    def test_no_esg_signals(self):
        raw = {"text": "new warehouse development announced"}
        assert score_esg_mandate(raw) == 0


class TestCompetitorAwareness:
    def test_leed_certified(self):
        raw = {"text": "LEED Gold certified building"}
        assert score_competitor_awareness(raw) == 20

    def test_generic_sustainability_certification(self):
        raw = {"text": "pursuing sustainability certification for the project"}
        assert score_competitor_awareness(raw) == 15

    def test_no_competitor_mention(self):
        raw = {"text": "new office building under construction"}
        assert score_competitor_awareness(raw) == 5


class TestDecisionMakerReachability:
    def test_direct_email_found(self):
        lead = {"contact_email": "jane@company.com", "contact_title": "Sustainability Director"}
        assert score_decision_maker_reachability(lead) == 20

    def test_linkedin_found(self):
        lead = {"contact_linkedin": "https://linkedin.com/in/jane", "contact_email": None}
        assert score_decision_maker_reachability(lead) == 15

    def test_domain_only(self):
        lead = {"contact_email": None, "contact_linkedin": None, "company_domain": "company.com"}
        assert score_decision_maker_reachability(lead) == 8

    def test_no_contact(self):
        lead = {"contact_email": None, "contact_linkedin": None}
        assert score_decision_maker_reachability(lead) == 0


class TestProjectScale:
    def test_very_large_project(self):
        raw = {"project_value": 60000000}
        assert score_project_scale(raw) == 20

    def test_large_project(self):
        raw = {"project_value": 25000000}
        assert score_project_scale(raw) == 15

    def test_medium_project(self):
        raw = {"project_value": 5000000}
        assert score_project_scale(raw) == 10

    def test_small_project(self):
        raw = {"project_value": 1000000}
        assert score_project_scale(raw) == 5


class TestTwoPassScoring:
    def test_pre_enrichment_score_excludes_dimension4(self):
        signal = {
            "source": "planning",
            "raw_data": {
                "project_size_sqm": 6000,
                "text": "green bond raised for LEED certified building",
                "project_value": 60000000,
            },
        }
        score = score_pre_enrichment(signal)
        # D1=20 + D2=20 + D3=20 + D5=20 = 80 max
        assert 0 <= score <= 80

    def test_post_enrichment_adds_dimension4(self):
        lead = {"contact_email": "jane@co.com", "contact_title": "Sustainability Director"}
        final = score_post_enrichment(pre_enrichment_score=60, lead=lead)
        assert final == 60 + 20  # 80

    def test_post_enrichment_no_contact(self):
        lead = {"contact_email": None, "contact_linkedin": None}
        final = score_post_enrichment(pre_enrichment_score=60, lead=lead)
        assert final == 60  # no addition


class TestTierComputation:
    def test_tier_1(self):
        assert compute_tier(85) == 1

    def test_tier_2(self):
        assert compute_tier(70) == 2

    def test_tier_3(self):
        assert compute_tier(50) == 3

    def test_tier_4(self):
        assert compute_tier(30) == 4

    def test_tier_boundary_80(self):
        assert compute_tier(80) == 1

    def test_tier_boundary_60(self):
        assert compute_tier(60) == 2

    def test_tier_boundary_40(self):
        assert compute_tier(40) == 3


class TestWeights:
    def test_default_weights_all_one(self):
        for v in DEFAULT_WEIGHTS.values():
            assert v == 1.0
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
cd /Users/anmolsam/bre-gtm-engine && python -m pytest tests/test_scorer.py -v
```
Expected: FAIL — `pipeline.scorer` module does not exist yet.

- [ ] **Step 3: Implement pipeline/scorer.py**

```python
"""Intent scoring — two-pass design.

Pass 1 (pre-enrichment): Dimensions 1, 2, 3, 5 → max 80 points.
Pass 2 (post-enrichment): Adds Dimension 4 (reachability) → max 100.
"""

from typing import Any

# Default weights — all 1.0, recalibrated by feedback loop
DEFAULT_WEIGHTS: dict[str, float] = {
    "project_signal_strength": 1.0,
    "esg_mandate": 1.0,
    "competitor_awareness": 1.0,
    "decision_maker_reachability": 1.0,
    "project_scale": 1.0,
}

# Keywords for text matching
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
    score = 5  # default: no competitor mention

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
    # Also check permit_value as fallback
    if not value:
        value = raw_data.get("permit_value", 0) or 0
    # Also check contract_value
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
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
cd /Users/anmolsam/bre-gtm-engine && python -m pytest tests/test_scorer.py -v
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add pipeline/scorer.py tests/test_scorer.py
git commit -m "feat: two-pass intent scorer with 5 dimensions, tier computation, and weight loading"
```

---

## Task 4: Persona Matcher

**Files:**
- Create: `pipeline/persona_matcher.py`
- Create: `tests/test_persona_matcher.py`

- [ ] **Step 1: Write failing tests — 7 personas + edge cases**

```python
"""Tests for persona matching — one per persona + edge cases."""

import pytest
from pipeline.persona_matcher import match_persona, PERSONAS


class TestGreenFinanceBorrower:
    def test_matches_green_bond_signal(self):
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "Company raised a green bond for sustainable development"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 1
        assert result["confidence"] > 0.5
        assert "breeam_new" in result["product_fit"]


class TestPlanningPermissionPursuer:
    def test_matches_planning_application(self):
        signal = {
            "source": "planning",
            "country": "UK",
            "raw_data": {"text": "planning application submitted to local planning authority"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 2
        assert result["confidence"] > 0.5


class TestESGReportBuilder:
    def test_matches_esg_report(self):
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "published annual ESG report with TCFD disclosure and GRESB submission"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 3
        assert "breeam_inuse" in result["product_fit"]


class TestLEEDSwitcher:
    def test_matches_leed_certified(self):
        signal = {
            "source": "leed",
            "country": "USA",
            "raw_data": {"text": "LEED Gold certified office building"},
        }
        lead = {"leed_status": "certified"}
        result = match_persona(signal, lead=lead)
        assert result["persona_id"] == 4
        assert result["confidence"] > 0.5


class TestAssetValueMaximizer:
    def test_matches_reit(self):
        signal = {
            "source": "sec_edgar",
            "country": "USA",
            "raw_data": {"text": "REIT with commercial property portfolio seeking to refinance assets"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 5
        assert "breeam_inuse" in result["product_fit"]


class TestPublicSectorComplier:
    def test_matches_contracts_finder(self):
        signal = {
            "source": "contracts",
            "country": "UK",
            "raw_data": {"text": "NHS trust construction project requiring sustainability assessment"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 6
        assert "academy" in result["product_fit"]


class TestIndustrialESGPioneer:
    def test_matches_industrial_permit(self):
        signal = {
            "source": "permits",
            "country": "USA",
            "raw_data": {"text": "warehouse distribution centre logistics facility ESG certified"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] == 7
        assert "breeam_new" in result["product_fit"]


class TestEdgeCases:
    def test_low_confidence_flags_manual_review(self):
        signal = {
            "source": "linkedin",
            "country": "UK",
            "raw_data": {"text": "generic office administrator position"},
        }
        result = match_persona(signal, lead={})
        assert result["confidence"] < 0.3
        assert result["needs_review"] is True

    def test_multi_persona_returns_highest(self):
        """Signal matching both Green Finance and ESG Report Builder."""
        signal = {
            "source": "green_finance",
            "country": "UK",
            "raw_data": {"text": "green bond raised, ESG report published with GRESB submission"},
        }
        result = match_persona(signal, lead={})
        assert result["persona_id"] in (1, 3)
        assert result["confidence"] > 0.3
        assert len(result["all_matches"]) >= 2
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_persona_matcher.py -v
```
Expected: FAIL — module not found.

- [ ] **Step 3: Implement pipeline/persona_matcher.py**

```python
"""Buyer persona matching — 7 BRE Group personas.

Each persona has a match function returning confidence 0.0-1.0.
"""

from typing import Any

# Persona definitions — id, name, keywords, source affinity, product fit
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
    """Score 0.0-1.0 based on keyword matches."""
    if not text:
        return 0.0
    text_lower = text.lower()
    matches = sum(1 for kw in keywords if kw.lower() in text_lower)
    if not matches:
        return 0.0
    return min(1.0, matches / max(2, len(keywords) * 0.4))


def _score_persona(
    persona_id: int,
    signal: dict[str, Any],
    lead: dict[str, Any],
) -> float:
    """Score a single persona against a signal+lead. Returns 0.0-1.0."""
    persona = PERSONAS[persona_id]
    text = str(signal.get("raw_data", {}).get("text", ""))
    source = signal.get("source", "")
    country = signal.get("country", "")

    confidence = 0.0

    # Keyword matching (up to 0.5)
    kw_score = _keyword_score(text, persona["keywords"])
    confidence += kw_score * 0.5

    # Source affinity boost
    confidence += persona["source_boost"].get(source, 0.0)

    # Country boost
    confidence += persona["country_boost"].get(country, 0.0)

    # LEED status boost (for persona 4)
    leed = lead.get("leed_status", "none")
    confidence += persona["leed_status_boost"].get(leed, 0.0)

    # BREEAM status boost
    breeam = lead.get("breeam_status", "none")
    confidence += persona["breeam_status_boost"].get(breeam, 0.0)

    return min(1.0, confidence)


def match_persona(
    signal: dict[str, Any],
    lead: dict[str, Any],
) -> dict[str, Any]:
    """Match a signal+lead to the best persona.

    Returns:
        dict with persona_id, confidence, product_fit, needs_review, all_matches.
    """
    scores = {}
    for pid in PERSONAS:
        scores[pid] = _score_persona(pid, signal, lead)

    # Sort by confidence descending
    ranked = sorted(scores.items(), key=lambda x: x[1], reverse=True)
    best_id, best_conf = ranked[0]

    # All matches above threshold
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
```

- [ ] **Step 4: Run tests to verify they pass**

```bash
python -m pytest tests/test_persona_matcher.py -v
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add pipeline/persona_matcher.py tests/test_persona_matcher.py
git commit -m "feat: 7 buyer persona matcher with keyword, source, country, and status scoring"
```

---

## Task 5: Compliance Module

**Files:**
- Create: `compliance/gdpr.py`
- Create: `compliance/canspam.py`
- Create: `compliance/legitimate_interest_assessment.md`
- Create: `tests/test_compliance.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for GDPR and CAN-SPAM compliance."""

import pytest
import pytest_asyncio
from compliance.gdpr import (
    generate_lia,
    handle_opt_out,
    check_retention,
    handle_sar,
    privacy_notice_footer,
)
from compliance.canspam import (
    validate_email,
    opt_out_footer,
    check_subject_deceptive,
)


class TestGDPR:
    def test_generate_lia_returns_markdown(self):
        lia = generate_lia()
        assert "BRE Group" in lia
        assert "legitimate interest" in lia.lower()
        assert "BREEAM" in lia

    @pytest.mark.asyncio
    async def test_handle_opt_out_adds_to_suppression(self, db_conn):
        await handle_opt_out(db_conn, "test@example.com")
        row = await db_conn.fetchrow(
            "SELECT * FROM suppression_list WHERE email = $1", "test@example.com"
        )
        assert row is not None
        assert row["reason"] == "opt_out"

    @pytest.mark.asyncio
    async def test_handle_opt_out_idempotent(self, db_conn):
        await handle_opt_out(db_conn, "test@example.com")
        await handle_opt_out(db_conn, "test@example.com")  # no error
        count = await db_conn.fetchval(
            "SELECT COUNT(*) FROM suppression_list WHERE email = $1", "test@example.com"
        )
        assert count == 1

    @pytest.mark.asyncio
    async def test_handle_sar_returns_all_data(self, db_conn):
        # Insert test lead
        await db_conn.execute(
            """INSERT INTO leads (company_name, contact_email, country)
               VALUES ($1, $2, $3)""",
            "Test Corp", "sar@example.com", "UK",
        )
        result = await handle_sar(db_conn, "sar@example.com")
        assert "leads" in result
        assert len(result["leads"]) == 1

    def test_privacy_notice_footer_contains_required_text(self):
        footer = privacy_notice_footer()
        assert "unsubscribe" in footer.lower() or "opt out" in footer.lower()
        assert "BRE" in footer


class TestCANSPAM:
    def test_validate_email_passes_valid(self):
        result = validate_email(
            subject="BREEAM certification for your project",
            body="Hello, we'd like to discuss...",
            physical_address="BRE Group, Bucknalls Lane, Watford, WD25 9XX, UK",
        )
        assert result["valid"] is True

    def test_validate_email_fails_no_address(self):
        result = validate_email(
            subject="BREEAM certification",
            body="Hello",
            physical_address="",
        )
        assert result["valid"] is False
        assert "physical_address" in result["errors"]

    def test_opt_out_footer_contains_unsubscribe(self):
        footer = opt_out_footer("https://example.com/unsubscribe")
        assert "unsubscribe" in footer.lower()
        assert "https://example.com/unsubscribe" in footer

    def test_check_subject_not_deceptive_passes(self):
        assert check_subject_deceptive("BREEAM for your logistics project", "We noticed your permit...") is False

    def test_check_subject_deceptive_catches_re(self):
        assert check_subject_deceptive("Re: Our conversation", "First cold email...") is True

    def test_check_subject_deceptive_catches_fwd(self):
        assert check_subject_deceptive("Fwd: Important document", "Cold outreach...") is True
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_compliance.py -v
```

- [ ] **Step 3: Implement compliance/gdpr.py**

```python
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
```

- [ ] **Step 4: Implement compliance/canspam.py**

```python
"""CAN-SPAM compliance validators for USA leads."""

import re
from typing import Any


def validate_email(
    subject: str,
    body: str,
    physical_address: str,
) -> dict[str, Any]:
    """Validate an email against CAN-SPAM requirements.

    Returns dict with 'valid' bool and 'errors' list.
    """
    errors = []

    if not physical_address or len(physical_address.strip()) < 10:
        errors.append("physical_address")

    if not subject or not subject.strip():
        errors.append("subject_empty")

    if check_subject_deceptive(subject, body):
        errors.append("subject_deceptive")

    return {"valid": len(errors) == 0, "errors": errors}


def opt_out_footer(unsubscribe_url: str) -> str:
    """Return CAN-SPAM compliant opt-out footer for USA emails."""
    return (
        "---\n"
        f"To unsubscribe from future emails, visit: {unsubscribe_url}\n"
        "You can also reply to this email with 'unsubscribe'.\n"
        "We will honor your request within 10 business days."
    )


def check_subject_deceptive(subject: str, body: str) -> bool:
    """Check if subject line is deceptive (fake Re:/Fwd: on cold outreach).

    Returns True if deceptive.
    """
    subject_stripped = subject.strip()

    # Fake reply/forward on what is clearly a first-touch email
    if re.match(r"^(Re|Fwd|FW|RE):\s", subject_stripped):
        return True

    return False
```

- [ ] **Step 5: Create compliance/legitimate_interest_assessment.md**

```python
# This is generated by calling compliance.gdpr.generate_lia()
# but we also store a static version for reference.
```

Write the file with the output of `generate_lia()`.

- [ ] **Step 6: Run tests**

```bash
python -m pytest tests/test_compliance.py -v
```
Expected: Non-DB tests pass. DB tests pass if Docker is running.

- [ ] **Step 7: Commit**

```bash
git add compliance/ tests/test_compliance.py
git commit -m "feat: GDPR and CAN-SPAM compliance with opt-out, SAR, retention, and validation"
```

---

## Task 6: Synthetic Test Fixtures

**Files:**
- Create: `tests/fixtures/synthetic_signals.json`

- [ ] **Step 1: Create 5 realistic synthetic signal fixtures**

```json
[
  {
    "country": "UK",
    "source": "planning",
    "signal_type": "planning_application",
    "company_name": "Meridian Developments Ltd",
    "project_name": "Canary Wharf Tower 3",
    "project_size_sqm": 45000,
    "location": "London",
    "postcode": "E14 5AB",
    "state": null,
    "contact_name": "Sarah Mitchell",
    "contact_title": "Head of Planning",
    "raw_data": {
      "planning_ref": "PA/2026/1234",
      "local_authority": "Tower Hamlets",
      "application_type": "Full Planning Permission",
      "project_size_sqm": 45000,
      "project_value": 85000000,
      "description": "Mixed-use development comprising 45,000 sqm of Grade A office space with ground floor retail and public realm improvements. Planning condition requires BREEAM Excellent.",
      "text": "Major planning application for sustainable commercial development. Local planning authority requires sustainability certification as planning condition. Green building standards mandated.",
      "decision_status": "pending",
      "application_date": "2026-02-15"
    }
  },
  {
    "country": "UK",
    "source": "contracts",
    "signal_type": "public_tender",
    "company_name": "NHS Property Services",
    "project_name": "Royal Manchester Hospital Extension",
    "project_size_sqm": 12000,
    "location": "Manchester",
    "postcode": "M13 9WL",
    "state": null,
    "contact_name": null,
    "contact_title": null,
    "raw_data": {
      "contract_title": "Design and Build of Hospital Extension — BREEAM Excellent Required",
      "buyer": "NHS Property Services",
      "contract_value": 35000000,
      "deadline": "2026-04-30",
      "cpv_codes": ["45000000", "85111000"],
      "text": "NHS trust construction project requiring sustainability assessment. Government mandates BREEAM for public sector healthcare buildings. HM Treasury Green Book requirement.",
      "keywords_matched": ["BREEAM", "sustainability", "NHS", "public sector"]
    }
  },
  {
    "country": "USA",
    "source": "permits",
    "signal_type": "building_permit",
    "company_name": "Prologis Inc",
    "project_name": "Houston Logistics Hub Phase 2",
    "project_size_sqm": 55742,
    "location": "Houston, TX",
    "postcode": null,
    "state": "TX",
    "contact_name": null,
    "contact_title": null,
    "raw_data": {
      "permit_holder": "Prologis Inc",
      "permit_value": 42000000,
      "building_type": "industrial_logistics",
      "sqft": 600000,
      "project_value": 42000000,
      "text": "Major industrial logistics warehouse distribution centre development. ESG-certified tenant requirements. Amazon and DHL among prospective tenants demanding sustainability credentials.",
      "permit_date": "2026-03-01",
      "city": "Houston"
    }
  },
  {
    "country": "USA",
    "source": "sec_edgar",
    "signal_type": "esg_filing",
    "company_name": "Boston Properties Inc",
    "project_name": null,
    "project_size_sqm": null,
    "location": "Boston, MA",
    "postcode": null,
    "state": "MA",
    "contact_name": null,
    "contact_title": null,
    "raw_data": {
      "cik": "1037540",
      "ticker": "BXP",
      "filing_type": "10-K",
      "filing_date": "2026-02-28",
      "text": "REIT with commercial property portfolio. Currently LEED certified across 60% of portfolio. Seeking additional sustainability certification for international investor requirements. ESG report published with net zero commitment by 2035. GRESB submission planned.",
      "excerpt": "The Company has committed to achieving sustainability certification across 100% of its portfolio by 2028, exploring both LEED and alternative international certification frameworks including BREEAM.",
      "project_value": 200000000
    }
  },
  {
    "country": "USA",
    "source": "leed",
    "signal_type": "leed_registration",
    "company_name": "Hines Real Estate",
    "project_name": "T3 Collingwood Austin",
    "project_size_sqm": 18580,
    "location": "Austin, TX",
    "postcode": null,
    "state": "TX",
    "contact_name": null,
    "contact_title": null,
    "raw_data": {
      "leed_level": "Gold",
      "registration_date": "2025-11-15",
      "project_type": "New Construction",
      "sqft": 200000,
      "text": "LEED Gold certified commercial office development. Hines expanding to UK and European markets. Dual certification being explored for international recognition.",
      "project_value": 75000000
    }
  }
]
```

- [ ] **Step 2: Commit**

```bash
git add tests/fixtures/synthetic_signals.json
git commit -m "feat: 5 synthetic signal fixtures for dry-run and testing"
```

---

## Task 7: UK Signal Sources

**Files:**
- Create: `pipeline/signals_uk.py`

- [ ] **Step 1: Implement pipeline/signals_uk.py**

```python
"""UK signal ingestion — 5 sources.

1. UK Planning Portal + local authority portals (ScraperAPI)
2. Companies House API (REST, key required)
3. Contracts Finder UK (gov.uk REST, no key)
4. Green Finance/ESG News (SerpAPI)
5. LinkedIn Jobs UK (ScraperAPI)
"""

import asyncio
import os
from typing import Any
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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Scrape UK planning portals for large applications."""
    signals: list[SignalRecord] = []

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


def _extract_planning_items(soup: BeautifulSoup, url: str) -> list[dict[str, Any]]:
    """Extract planning application data from HTML.

    This is necessarily fragile — each portal has different structure.
    Returns list of dicts with available fields.
    """
    items: list[dict[str, Any]] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Search Companies House for newly incorporated property/development companies."""
    signals: list[SignalRecord] = []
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
                profile = {}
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
                officers = []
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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Search Contracts Finder for sustainability/construction tenders."""
    signals: list[SignalRecord] = []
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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Search Google News via SerpAPI for UK green finance announcements."""
    signals: list[SignalRecord] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Scrape LinkedIn job postings for UK sustainability roles."""
    signals: list[SignalRecord] = []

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
    import re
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


async def fetch_all_uk(run_id: UUID | None = None) -> list[SignalRecord]:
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

    signals: list[SignalRecord] = []
    source_names = ["planning", "companies_house", "contracts", "green_finance", "linkedin"]
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            print(f"[signals_uk] {source_names[i]} failed: {result}")
        else:
            signals.extend(result)

    return signals


```

- [ ] **Step 2: Commit**

```bash
git add pipeline/signals_uk.py
git commit -m "feat: UK signal ingestion — 5 sources (planning, Companies House, Contracts Finder, news, LinkedIn)"
```

---

## Task 8: USA Signal Sources

**Files:**
- Create: `pipeline/signals_usa.py`

- [ ] **Step 1: Implement pipeline/signals_usa.py**

```python
"""USA signal ingestion — 5 sources.

1. Building Permits (Census Bureau + city portals)
2. SEC EDGAR ESG filings
3. LEED Project Database (usgbc.org)
4. Green Finance/ESG News (SerpAPI)
5. LinkedIn Jobs USA (ScraperAPI)
"""

import asyncio
import os
from typing import Any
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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Fetch building permits from Census Bureau and city portals."""
    signals: list[SignalRecord] = []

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


def _extract_permit_items(soup: BeautifulSoup, city: str) -> list[dict[str, Any]]:
    """Extract permit data from city portal HTML."""
    items: list[dict[str, Any]] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Search SEC EDGAR for ESG-related 10-K/10-Q filings."""
    signals: list[SignalRecord] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Scrape LEED project database from usgbc.org."""
    signals: list[SignalRecord] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Search Google News for USA green finance announcements."""
    signals: list[SignalRecord] = []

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
    run_id: UUID | None = None,
) -> list[SignalRecord]:
    """Scrape LinkedIn job postings for USA sustainability roles."""
    signals: list[SignalRecord] = []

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
    import re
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


async def fetch_all_usa(run_id: UUID | None = None) -> list[SignalRecord]:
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

    signals: list[SignalRecord] = []
    source_names = ["permits", "sec_edgar", "leed", "green_finance", "linkedin"]
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            print(f"[signals_usa] {source_names[i]} failed: {result}")
        else:
            signals.extend(result)

    return signals
```

- [ ] **Step 2: Commit**

```bash
git add pipeline/signals_usa.py
git commit -m "feat: USA signal ingestion — 5 sources (permits, SEC EDGAR, LEED DB, news, LinkedIn)"
```

---

## Task 9: Enrichment Pipeline

**Files:**
- Create: `pipeline/enrichment.py`
- Create: `tests/test_enrichment.py`

- [ ] **Step 1: Write failing tests for enrichment**

```python
"""Tests for enrichment pipeline — merge logic, scoring."""

import pytest
from pipeline.enrichment import (
    calculate_enrichment_score,
    merge_enrichment_data,
)


class TestEnrichmentScore:
    def test_full_enrichment(self):
        data = {
            "contact_email": "jane@co.com",
            "contact_phone": "+44123456789",
            "contact_linkedin": "https://linkedin.com/in/jane",
            "company_size": "500-1000",
            "company_revenue_est": "£50M",
            "breeam_status": "assessor",
            "additional_contacts": [{"name": "John"}],
        }
        score = calculate_enrichment_score(data)
        # email(30) + phone(10) + linkedin(15) + size(10) + revenue(10) + breeam(15) + multi(10) = 100
        assert score == 100

    def test_email_only(self):
        data = {"contact_email": "jane@co.com"}
        score = calculate_enrichment_score(data)
        assert score == 30

    def test_no_data(self):
        score = calculate_enrichment_score({})
        assert score == 0


class TestMergeLogic:
    def test_apollo_takes_priority(self):
        apollo = {"contact_email": "apollo@co.com", "contact_name": "Apollo Jane"}
        companies_house = {"contact_name": "CH Director", "contact_title": "Director"}
        result = merge_enrichment_data(apollo=apollo, companies_house=companies_house)
        assert result["contact_email"] == "apollo@co.com"
        assert result["contact_name"] == "Apollo Jane"

    def test_companies_house_fallback(self):
        apollo = {}
        companies_house = {"contact_name": "CH Director", "contact_title": "Director"}
        result = merge_enrichment_data(apollo=apollo, companies_house=companies_house)
        assert result["contact_name"] == "CH Director"

    def test_empty_merge(self):
        result = merge_enrichment_data()
        assert result["contact_email"] is None
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_enrichment.py -v
```

- [ ] **Step 3: Implement pipeline/enrichment.py**

```python
"""Lead enrichment — Apollo.io, Companies House, LinkedIn, BREEAM assessor.

Runs on signals where processed=true and pre_enrichment_score > 40.
Queries multiple sources concurrently, merges results into a lead record.
"""

import asyncio
import json
import os
from typing import Any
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


def calculate_enrichment_score(data: dict[str, Any]) -> int:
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
    apollo: dict[str, Any] | None = None,
    companies_house: dict[str, Any] | None = None,
    linkedin: dict[str, Any] | None = None,
    breeam: dict[str, Any] | None = None,
) -> dict[str, Any]:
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
    company_domain: str | None = None,
) -> dict[str, Any]:
    """Enrich via Apollo.io — find contacts by company + title."""
    api_key = os.environ.get("APOLLO_API_KEY", "")
    if not api_key:
        return {}

    result: dict[str, Any] = {}
    additional: list[dict[str, Any]] = []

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
) -> dict[str, Any]:
    """Enrich via Companies House — directors and charges."""
    api_key = os.environ.get("COMPANIES_HOUSE_API_KEY", "")
    if not api_key:
        return {}

    base_url = "https://api.company-information.service.gov.uk"
    result: dict[str, Any] = {"directors": []}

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
) -> dict[str, Any]:
    """Enrich via LinkedIn company page scraping."""
    result: dict[str, Any] = {}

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
) -> dict[str, Any]:
    """Check if company has licensed BREEAM assessors."""
    result: dict[str, Any] = {"breeam_status": "none"}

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
    signal_row: dict[str, Any],
    run_id: UUID | None = None,
    dry_run: bool = False,
) -> dict[str, Any] | None:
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
            "company_revenue_est": "£10M-£50M",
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
    run_id: UUID | None = None,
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
```

- [ ] **Step 4: Run tests**

```bash
python -m pytest tests/test_enrichment.py -v
```
Expected: Non-DB tests pass.

- [ ] **Step 5: Commit**

```bash
git add pipeline/enrichment.py tests/test_enrichment.py
git commit -m "feat: enrichment pipeline with Apollo, Companies House, LinkedIn, BREEAM assessor"
```

---

## Task 10: Outreach Generator

**Files:**
- Create: `pipeline/outreach_generator.py`
- Create: `tests/test_outreach.py`

- [ ] **Step 1: Write failing tests for outreach validation**

```python
"""Tests for outreach generation — validation logic."""

import pytest
from pipeline.outreach_generator import (
    validate_outreach,
    select_model,
    build_system_prompt,
    build_user_prompt,
)


class TestValidation:
    def test_valid_outreach(self):
        outreach = {
            "email_subject": "BREEAM for Canary Wharf Tower 3",
            "email_touch_1": " ".join(["word"] * 100),  # 100 words
            "email_touch_2": " ".join(["word"] * 80),
            "email_touch_3": " ".join(["word"] * 80),
            "linkedin_connect": "a" * 250,
            "linkedin_inmail": "a" * 350,
        }
        result = validate_outreach(outreach)
        assert result["valid"] is True

    def test_subject_too_long(self):
        outreach = {
            "email_subject": "a" * 65,
            "email_touch_1": "Hello",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final touch",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False
        assert "email_subject" in result["errors"]

    def test_touch1_too_long(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": " ".join(["word"] * 160),  # >150 words
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False

    def test_linkedin_connect_too_long(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "a" * 310,
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False

    def test_competitor_negativity_detected(self):
        outreach = {
            "email_subject": "Subject",
            "email_touch_1": "LEED is inferior to BREEAM and you should switch",
            "email_touch_2": "Follow up",
            "email_touch_3": "Final",
            "linkedin_connect": "Hi",
            "linkedin_inmail": "Hello",
        }
        result = validate_outreach(outreach)
        assert result["valid"] is False
        assert "competitor_negativity" in result["errors"]


class TestModelSelection:
    def test_tier1_gets_opus(self):
        assert select_model(tier=1) == "claude-opus-4-6"

    def test_tier2_gets_sonnet(self):
        assert select_model(tier=2) == "claude-sonnet-4-6"

    def test_tier3_gets_sonnet(self):
        assert select_model(tier=3) == "claude-sonnet-4-6"


class TestPromptBuilding:
    def test_system_prompt_contains_statistics(self):
        prompt = build_system_prompt()
        assert "600,000" in prompt
        assert "BREEAM" in prompt
        assert "3-12%" in prompt

    def test_user_prompt_includes_variables(self):
        prompt = build_user_prompt(
            persona="The Planning Permission Pursuer",
            trigger_event="filed planning application PA/2026/1234",
            company_name="Meridian Developments",
            project_name="Canary Wharf Tower 3",
            project_size="45,000 sqm",
            location="London",
            contact_name="Sarah Mitchell",
            contact_title="Head of Planning",
            pain_point="LPA requiring BREEAM as planning condition",
            bre_product_fit=["breeam_new"],
            country="UK",
        )
        assert "Meridian Developments" in prompt
        assert "PA/2026/1234" in prompt
        assert "Sarah Mitchell" in prompt
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_outreach.py -v
```

- [ ] **Step 3: Implement pipeline/outreach_generator.py**

```python
"""AI outreach generation via Claude API.

Generates hyper-personalized multi-touch sequences.
Tier 1 → Opus, Tier 2-3 → Sonnet.
"""

import asyncio
import json
import os
from typing import Any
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
    return """You are a senior business development manager at BRE Group, the organization behind BREEAM — the world's leading building sustainability certification used on over 600,000 buildings globally in 90+ countries.

Key BREEAM statistics to use naturally (don't list them all):
- 3-12% rental premium for BREEAM certified buildings
- 8-10% sale price premium
- 600,000+ registered buildings globally
- BREEAM mandatory for >£2M public sector projects in the UK
- North America certifications grew 90%+ in 2025
- BREEAM accepted by GRESB, UNPRI, EU Taxonomy

Writing style:
- Professional but not corporate/stiff — built environment professionals respond to peers, not salespeople
- Specific — reference their exact project/trigger event
- Evidence-based — use real statistics where natural
- Brief — first touch under 150 words, follow-ups under 100 words
- Never mention competitors negatively — position BREEAM's strengths, not others' weaknesses
- Always end with a low-friction CTA (15-minute call, not a demo)

Output MUST be valid JSON with exactly these keys:
email_subject, email_touch_1, email_touch_2, email_touch_3, linkedin_connect, linkedin_inmail"""


def build_user_prompt(
    persona: str,
    trigger_event: str,
    company_name: str,
    project_name: str | None,
    project_size: str | None,
    location: str | None,
    contact_name: str | None,
    contact_title: str | None,
    pain_point: str,
    bre_product_fit: list[str],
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


def validate_outreach(outreach: dict[str, Any]) -> dict[str, Any]:
    """Validate outreach content against constraints."""
    errors = []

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
    lead: dict[str, Any],
    persona: dict[str, Any],
    signal: dict[str, Any],
    dry_run: bool = False,
) -> dict[str, Any] | None:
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
    run_id: UUID | None = None,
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
        personas = {}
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
```

- [ ] **Step 4: Run tests**

```bash
python -m pytest tests/test_outreach.py -v
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add pipeline/outreach_generator.py tests/test_outreach.py
git commit -m "feat: Claude API outreach generator with model routing, validation, and retry"
```

---

## Task 11: Delivery Queue & Timezone Resolution

**Files:**
- Create: `pipeline/delivery.py`
- Create: `tests/test_delivery.py`

- [ ] **Step 1: Write failing tests**

```python
"""Tests for delivery queue — scheduling, timezone, suppression."""

import pytest
from datetime import datetime, timezone
from pipeline.delivery import (
    resolve_timezone,
    US_TIMEZONE_MAP,
    should_suppress,
    build_delivery_entries,
)


class TestTimezoneResolution:
    def test_uk_lead(self):
        assert resolve_timezone("UK", state=None) == "Europe/London"

    def test_usa_texas(self):
        assert resolve_timezone("USA", state="TX") == "America/Chicago"

    def test_usa_california(self):
        assert resolve_timezone("USA", state="CA") == "America/Los_Angeles"

    def test_usa_new_york(self):
        assert resolve_timezone("USA", state="NY") == "America/New_York"

    def test_usa_unknown_defaults_eastern(self):
        assert resolve_timezone("USA", state="XX") == "America/New_York"

    def test_usa_indiana_defaults_eastern(self):
        assert resolve_timezone("USA", state="IN") == "America/New_York"


class TestSuppression:
    @pytest.mark.asyncio
    async def test_suppressed_email_blocks(self, db_conn):
        await db_conn.execute(
            "INSERT INTO suppression_list (email, reason) VALUES ($1, $2)",
            "blocked@example.com", "opt_out",
        )
        result = await should_suppress(db_conn, "blocked@example.com", "Test Corp")
        assert result is True

    @pytest.mark.asyncio
    async def test_unsuppressed_email_passes(self, db_conn):
        result = await should_suppress(db_conn, "clean@example.com", "Test Corp")
        assert result is False


class TestBuildDeliveryEntries:
    def test_creates_email_and_linkedin_entries(self):
        outreach = {
            "id": "test-outreach-id",
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "linkedin_connect": "Hi there",
        }
        lead = {"id": "test-lead-id", "country": "UK", "tier": 1}

        entries = build_delivery_entries(outreach, lead, timezone_str="Europe/London")
        channels = [e["channel"] for e in entries]
        assert "email" in channels
        assert "linkedin_connect" in channels

    def test_priority_matches_tier(self):
        outreach = {
            "id": "test-outreach-id",
            "email_subject": "Subject",
            "email_touch_1": "Hello",
            "linkedin_connect": "Hi",
        }
        lead = {"id": "test-lead-id", "country": "UK", "tier": 2}
        entries = build_delivery_entries(outreach, lead, timezone_str="Europe/London")
        assert all(e["priority"] == 2 for e in entries)
```

- [ ] **Step 2: Run tests to verify they fail**

```bash
python -m pytest tests/test_delivery.py -v
```

- [ ] **Step 3: Implement pipeline/delivery.py**

```python
"""Delivery queue builder — formats outreach for manual send.

Handles timezone resolution, suppression checks, compliance footers,
and multi-touch scheduling.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from compliance.gdpr import privacy_notice_footer
from compliance.canspam import validate_email, opt_out_footer

# US state → timezone mapping
US_TIMEZONE_MAP = {
    # Eastern
    "CT": "America/New_York", "DC": "America/New_York", "DE": "America/New_York",
    "FL": "America/New_York", "GA": "America/New_York", "IN": "America/New_York",
    "MA": "America/New_York", "MD": "America/New_York", "ME": "America/New_York",
    "MI": "America/New_York", "NC": "America/New_York", "NH": "America/New_York",
    "NJ": "America/New_York", "NY": "America/New_York", "OH": "America/New_York",
    "PA": "America/New_York", "RI": "America/New_York", "SC": "America/New_York",
    "VA": "America/New_York", "VT": "America/New_York", "WV": "America/New_York",
    # Central
    "AL": "America/Chicago", "AR": "America/Chicago", "IA": "America/Chicago",
    "IL": "America/Chicago", "KS": "America/Chicago", "KY": "America/Chicago",
    "LA": "America/Chicago", "MN": "America/Chicago", "MO": "America/Chicago",
    "MS": "America/Chicago", "ND": "America/Chicago", "NE": "America/Chicago",
    "OK": "America/Chicago", "SD": "America/Chicago", "TN": "America/Chicago",
    "TX": "America/Chicago", "WI": "America/Chicago",
    # Mountain
    "AZ": "America/Phoenix", "CO": "America/Denver", "ID": "America/Boise",
    "MT": "America/Denver", "NM": "America/Denver", "UT": "America/Denver",
    "WY": "America/Denver",
    # Pacific
    "CA": "America/Los_Angeles", "NV": "America/Los_Angeles",
    "OR": "America/Los_Angeles", "WA": "America/Los_Angeles",
    # Other
    "AK": "America/Anchorage", "HI": "Pacific/Honolulu",
}


def resolve_timezone(country: str, state: str | None = None) -> str:
    """Resolve timezone from country and state."""
    if country == "UK":
        return "Europe/London"
    if state and state.upper() in US_TIMEZONE_MAP:
        return US_TIMEZONE_MAP[state.upper()]
    return "America/New_York"  # Default to Eastern for USA


async def should_suppress(
    conn,
    email: str | None,
    company_name: str | None,
) -> bool:
    """Check if a lead should be suppressed."""
    if email:
        row = await conn.fetchrow(
            "SELECT id FROM suppression_list WHERE email = $1", email
        )
        if row:
            return True

    if company_name:
        row = await conn.fetchrow(
            "SELECT id FROM suppression_list WHERE company_name = $1", company_name
        )
        if row:
            return True

    return False


def build_delivery_entries(
    outreach: dict[str, Any],
    lead: dict[str, Any],
    timezone_str: str,
) -> list[dict[str, Any]]:
    """Build delivery queue entries from outreach record."""
    entries = []
    now = datetime.now(timezone.utc)
    tier = lead.get("tier", 4)
    country = lead.get("country", "UK")
    compliance_basis = "legitimate_interest" if country == "UK" else "consent"

    # Append compliance footer to email messages
    if country == "UK":
        footer = "\n\n" + privacy_notice_footer()
    else:
        physical_address = os.environ.get(
            "CANSPAM_PHYSICAL_ADDRESS",
            "BRE Group, Bucknalls Lane, Watford, WD25 9XX, UK",
        )
        footer = "\n\n" + opt_out_footer("https://bregroup.com/unsubscribe")
        footer += f"\n{physical_address}"

    # Email touch 1 — immediate
    if outreach.get("email_touch_1"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_1"] + footer,
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # Email touch 2 — day 5
    if outreach.get("email_touch_2"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_2"] + footer,
            "scheduled_at": now + timedelta(days=5),
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # Email touch 3 — day 14
    if outreach.get("email_touch_3"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "email",
            "subject": outreach.get("email_subject", ""),
            "message": outreach["email_touch_3"] + footer,
            "scheduled_at": now + timedelta(days=14),
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # LinkedIn connect — immediate
    if outreach.get("linkedin_connect"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "linkedin_connect",
            "subject": None,
            "message": outreach["linkedin_connect"],
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    # LinkedIn InMail — immediate (for premium contacts)
    if outreach.get("linkedin_inmail"):
        entries.append({
            "lead_id": lead["id"],
            "outreach_id": outreach["id"],
            "channel": "linkedin_inmail",
            "subject": None,
            "message": outreach["linkedin_inmail"],
            "scheduled_at": now,
            "timezone": timezone_str,
            "status": "queued",
            "priority": tier,
            "compliance_basis": compliance_basis,
            "country": country,
        })

    return entries


async def run_delivery_queue(
    pool,
    run_id: UUID | None = None,
) -> int:
    """Build delivery queue for all outreach records without queue entries."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """SELECT o.*, l.id as lead_id, l.country, l.tier,
                      l.contact_email, l.company_name,
                      s.state
               FROM outreach o
               JOIN leads l ON o.lead_id = l.id
               JOIN signals s ON l.signal_id = s.id
               LEFT JOIN delivery_queue dq ON dq.outreach_id = o.id
               WHERE dq.id IS NULL
               ORDER BY l.tier ASC"""
        )

    count = 0
    async with pool.acquire() as conn:
        for row in rows:
            row = dict(row)

            # Suppression check
            if await should_suppress(conn, row.get("contact_email"), row.get("company_name")):
                continue

            # CAN-SPAM validation for USA leads
            if row["country"] == "USA":
                physical_address = os.environ.get("CANSPAM_PHYSICAL_ADDRESS", "")
                validation = validate_email(
                    subject=row.get("email_subject", ""),
                    body=row.get("email_touch_1", ""),
                    physical_address=physical_address,
                )
                if not validation["valid"]:
                    print(f"[delivery] CAN-SPAM validation failed for {row.get('company_name')}: {validation['errors']}")
                    continue

            tz = resolve_timezone(row["country"], row.get("state"))
            entries = build_delivery_entries(row, row, tz)

            for entry in entries:
                await conn.execute(
                    """INSERT INTO delivery_queue
                       (lead_id, outreach_id, channel, subject, message,
                        scheduled_at, timezone, status, priority,
                        compliance_basis, country)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)""",
                    entry["lead_id"], entry["outreach_id"], entry["channel"],
                    entry["subject"], entry["message"], entry["scheduled_at"],
                    entry["timezone"], entry["status"], entry["priority"],
                    entry["compliance_basis"], entry["country"],
                )
                count += 1

    return count


async def generate_daily_report(pool) -> dict[str, Any]:
    """Generate daily pipeline JSON report."""
    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, p.name as persona_name,
                      s.project_name, s.source
               FROM leads l
               LEFT JOIN personas p ON l.persona_id = p.id
               LEFT JOIN signals s ON l.signal_id = s.id
               WHERE l.created_at > NOW() - INTERVAL '24 hours'
               ORDER BY l.intent_score DESC"""
        )

        queue = await conn.fetch(
            """SELECT dq.*, l.company_name, l.contact_name, l.contact_email
               FROM delivery_queue dq
               JOIN leads l ON dq.lead_id = l.id
               WHERE dq.scheduled_at::date = CURRENT_DATE
               ORDER BY dq.priority ASC"""
        )

    report = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "leads": [],
        "queue": [],
        "summary": {
            "total_leads": len(leads),
            "total_queued": len(queue),
        },
    }

    for lead in leads:
        report["leads"].append({
            "company": lead["company_name"],
            "contact": lead["contact_name"],
            "email": lead["contact_email"],
            "score": lead["intent_score"],
            "tier": lead["tier"],
            "persona": lead["persona_name"],
            "project": lead["project_name"],
            "source": lead["source"],
        })

    for item in queue:
        report["queue"].append({
            "company": item["company_name"],
            "contact": item["contact_name"],
            "channel": item["channel"],
            "subject": item["subject"],
            "message": item["message"][:200],
            "scheduled_at": item["scheduled_at"].isoformat() if item["scheduled_at"] else None,
            "priority": item["priority"],
        })

    return report
```

- [ ] **Step 4: Run tests**

```bash
python -m pytest tests/test_delivery.py -v
```
Expected: All PASS.

- [ ] **Step 5: Commit**

```bash
git add pipeline/delivery.py tests/test_delivery.py
git commit -m "feat: delivery queue builder with timezone resolution, suppression, and daily report"
```

---

## Task 12: Feedback Loop

**Files:**
- Create: `pipeline/feedback_loop.py`

- [ ] **Step 1: Implement pipeline/feedback_loop.py**

```python
"""Performance tracking and scoring recalibration.

Aggregates reply/meeting rates by persona, source, touch.
Recalibrates scoring weights when thresholds are met.
"""

import json
from datetime import datetime, timezone
from typing import Any
from uuid import UUID


async def compute_metrics(pool) -> dict[str, Any]:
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


async def recalibrate_scoring_weights(pool, metrics: dict[str, Any]) -> bool:
    """Recalibrate scoring weights based on reply rates per source.

    Only runs when total_replies >= 50. Returns True if weights were updated.
    """
    if metrics["total_replies"] < 50:
        return False

    source_data = metrics["reply_by_source"]
    if not source_data:
        return False

    # Calculate reply rate per source
    rates = {}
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


async def recalibrate_persona_confidence(pool, metrics: dict[str, Any]) -> bool:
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


async def run_feedback_loop(pool) -> dict[str, Any]:
    """Run the full feedback loop: compute metrics, recalibrate if thresholds met."""
    metrics = await compute_metrics(pool)

    weights_updated = await recalibrate_scoring_weights(pool, metrics)
    confidence_updated = await recalibrate_persona_confidence(pool, metrics)

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "metrics": metrics,
        "recalibration": {
            "scoring_weights_updated": weights_updated,
            "persona_confidence_updated": confidence_updated,
        },
    }

    return report
```

- [ ] **Step 2: Commit**

```bash
git add pipeline/feedback_loop.py
git commit -m "feat: feedback loop with metrics aggregation and scoring weight recalibration"
```

---

## Task 13: CLI Orchestrator & Rich Dashboard

**Files:**
- Create: `agent.py`

- [ ] **Step 1: Implement agent.py**

```python
"""BRE GTM Engine — Master CLI Orchestrator.

Usage:
    python3 agent.py --run full              # All stages sequentially
    python3 agent.py --run uk                # UK signals only
    python3 agent.py --run usa               # USA signals only
    python3 agent.py --run enrich            # Enrich signals with pre_enrichment_score >40
    python3 agent.py --run score             # Score unprocessed signals
    python3 agent.py --run outreach          # Generate outreach for enriched leads
    python3 agent.py --run deliver           # Build delivery queue independently
    python3 agent.py --run report            # Performance report
    python3 agent.py --run retention         # Check GDPR data retention (flag leads >24 months)
    python3 agent.py --dry-run               # Synthetic pipeline, no API calls
    python3 agent.py --country UK --tier 1   # Filter by country and tier
    python3 agent.py --suppress email --reason opt_out
"""

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.layout import Layout
from dotenv import load_dotenv

load_dotenv()

console = Console()


async def run_signals_uk(pool, run_id, dry_run=False):
    """Ingest UK signals."""
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="UK")

    from pipeline.signals_uk import fetch_all_uk
    from pipeline import upsert_signals
    signals = await fetch_all_uk(run_id)
    count = await upsert_signals(pool, signals)
    return count


async def run_signals_usa(pool, run_id, dry_run=False):
    """Ingest USA signals."""
    if dry_run:
        return await _load_synthetic_signals(pool, run_id, country="USA")

    from pipeline.signals_usa import fetch_all_usa
    from pipeline import upsert_signals
    signals = await fetch_all_usa(run_id)
    count = await upsert_signals(pool, signals)
    return count


async def run_scoring(pool, run_id):
    """Score all unprocessed signals (Pass 1)."""
    from pipeline.scorer import score_pre_enrichment, load_scoring_weights

    weights = await load_scoring_weights(pool)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM signals WHERE processed = FALSE"
        )

    count = 0
    async with pool.acquire() as conn:
        for row in rows:
            signal = {
                "source": row["source"],
                "raw_data": row["raw_data"] if isinstance(row["raw_data"], dict) else json.loads(row["raw_data"]),
            }
            score = score_pre_enrichment(signal, weights)

            await conn.execute(
                """UPDATE signals
                   SET pre_enrichment_score = $1, processed = TRUE, run_id = $2
                   WHERE id = $3""",
                score, run_id, row["id"],
            )
            count += 1

    return count


async def run_post_scoring(pool, run_id):
    """Score Pass 2 — add Dimension 4 after enrichment."""
    from pipeline.scorer import score_post_enrichment, compute_tier, load_scoring_weights
    from pipeline.persona_matcher import match_persona

    weights = await load_scoring_weights(pool)

    async with pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.pre_enrichment_score, s.raw_data as signal_raw_data,
                      s.source as signal_source, s.country as signal_country
               FROM leads l
               JOIN signals s ON l.signal_id = s.id
               WHERE l.intent_score IS NULL"""
        )

    count = 0
    async with pool.acquire() as conn:
        for lead in leads:
            lead_dict = {
                "contact_email": lead["contact_email"],
                "contact_linkedin": lead["contact_linkedin"],
                "contact_title": lead["contact_title"],
            }
            pre_score = lead["pre_enrichment_score"] or 0
            final_score = score_post_enrichment(pre_score, lead_dict, weights)
            tier = compute_tier(final_score)

            # Persona matching
            raw_data = lead["signal_raw_data"]
            if isinstance(raw_data, str):
                raw_data = json.loads(raw_data)
            signal_for_persona = {
                "source": lead["signal_source"],
                "country": lead["signal_country"],
                "raw_data": raw_data,
            }
            persona_result = match_persona(signal_for_persona, lead_dict)

            await conn.execute(
                """UPDATE leads
                   SET intent_score = $1, tier = $2,
                       persona_id = $3, persona_confidence = $4,
                       bre_product_fit = $5, run_id = $6
                   WHERE id = $7""",
                final_score, tier,
                persona_result["persona_id"],
                persona_result["confidence"],
                persona_result["product_fit"],
                run_id, lead["id"],
            )

            # Also update the signal's intent_score
            await conn.execute(
                "UPDATE signals SET intent_score = $1 WHERE id = $2",
                final_score, lead["signal_id"],
            )

            count += 1

    return count


async def run_enrichment(pool, run_id, dry_run=False):
    """Enrich qualifying signals."""
    from pipeline.enrichment import run_enrichment as _run_enrichment
    return await _run_enrichment(pool, run_id, dry_run)


async def run_outreach(pool, run_id, dry_run=False):
    """Generate outreach."""
    from pipeline.outreach_generator import run_outreach_generation
    return await run_outreach_generation(pool, run_id, dry_run)


async def run_delivery(pool, run_id):
    """Build delivery queue."""
    from pipeline.delivery import run_delivery_queue
    return await run_delivery_queue(pool, run_id)


async def run_report(pool):
    """Generate performance report."""
    from pipeline.feedback_loop import run_feedback_loop
    report = await run_feedback_loop(pool)

    report_path = Path("results") / f"performance_report_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))

    return report


async def run_daily_report(pool):
    """Generate daily pipeline report."""
    from pipeline.delivery import generate_daily_report

    report = await generate_daily_report(pool)

    report_path = Path("results") / f"daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json"
    report_path.parent.mkdir(exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))

    return report


async def _load_synthetic_signals(pool, run_id, country=None):
    """Load synthetic fixtures into DB for dry-run."""
    fixtures_path = Path("tests/fixtures/synthetic_signals.json")
    fixtures = json.loads(fixtures_path.read_text())

    if country:
        fixtures = [f for f in fixtures if f["country"] == country]

    from pipeline import SignalRecord, upsert_signals

    signals = [
        SignalRecord(
            country=f["country"],
            source=f["source"],
            signal_type=f["signal_type"],
            company_name=f["company_name"],
            project_name=f.get("project_name"),
            project_size_sqm=f.get("project_size_sqm"),
            location=f.get("location"),
            postcode=f.get("postcode"),
            state=f.get("state"),
            contact_name=f.get("contact_name"),
            contact_title=f.get("contact_title"),
            raw_data=f["raw_data"],
            run_id=run_id,
        )
        for f in fixtures
    ]

    return await upsert_signals(pool, signals)


async def suppress_email(pool, email, reason):
    """Add email to suppression list."""
    async with pool.acquire() as conn:
        await conn.execute(
            """INSERT INTO suppression_list (email, reason, added_by)
               VALUES ($1, $2, 'cli')
               ON CONFLICT (email) DO NOTHING""",
            email, reason,
        )
    console.print(f"[green]Suppressed {email} (reason: {reason})[/green]")


def build_dashboard(stats: dict) -> Panel:
    """Build Rich dashboard panel from pipeline stats."""
    layout = Layout()

    # Signals table
    signals_table = Table(title="Signals", show_header=True)
    signals_table.add_column("Source", style="cyan")
    signals_table.add_column("UK", justify="right")
    signals_table.add_column("USA", justify="right")

    uk = stats.get("signals_uk", {})
    usa = stats.get("signals_usa", {})
    for source in ["planning", "companies_house", "contracts", "green_finance", "linkedin",
                    "permits", "sec_edgar", "leed"]:
        uk_count = uk.get(source, 0)
        usa_count = usa.get(source, 0)
        if uk_count or usa_count:
            signals_table.add_row(source, str(uk_count), str(usa_count))

    signals_table.add_row("[bold]Total[/bold]",
                         f"[bold]{sum(uk.values())}[/bold]",
                         f"[bold]{sum(usa.values())}[/bold]")

    # Personas table
    persona_table = Table(title="Personas", show_header=True)
    persona_table.add_column("Persona", style="green")
    persona_table.add_column("UK", justify="right")
    persona_table.add_column("USA", justify="right")

    for p in stats.get("personas", []):
        persona_table.add_row(p["name"], str(p.get("uk", 0)), str(p.get("usa", 0)))

    # Summary
    tiers = stats.get("tiers", {})
    queue = stats.get("queue", {})
    top_lead = stats.get("top_lead", {})

    summary = (
        f"[bold]TIERS[/bold]  T1: {tiers.get(1, 0)} | T2: {tiers.get(2, 0)} | "
        f"T3: {tiers.get(3, 0)} | Monitor: {tiers.get(4, 0)}\n"
        f"[bold]QUEUE[/bold]  Email: {queue.get('email', 0)} | LinkedIn: {queue.get('linkedin', 0)}\n"
    )

    if top_lead:
        summary += (
            f"[bold]TOP LEAD[/bold]: {top_lead.get('company', 'N/A')} — "
            f"Score: {top_lead.get('score', 0)} | {top_lead.get('persona', 'N/A')}\n"
        )

    pipeline_value = stats.get("pipeline_value", 0)
    summary += f"[bold]PIPELINE VALUE[/bold]: ~£{pipeline_value:,.0f}"

    content = f"{signals_table}\n\n{persona_table}\n\n{summary}"

    return Panel(
        content,
        title=f"[bold blue]BRE GTM Engine — Pipeline Run {datetime.now().strftime('%Y-%m-%d %H:%M')}[/bold blue]",
        border_style="blue",
    )


async def collect_dashboard_stats(pool) -> dict:
    """Collect stats for the dashboard."""
    stats: dict = {"signals_uk": {}, "signals_usa": {}, "personas": [], "tiers": {}, "queue": {}}

    async with pool.acquire() as conn:
        # Signals by source and country
        rows = await conn.fetch(
            "SELECT country, source, COUNT(*) as cnt FROM signals GROUP BY country, source"
        )
        for r in rows:
            key = "signals_uk" if r["country"] == "UK" else "signals_usa"
            stats[key][r["source"]] = r["cnt"]

        # Personas by country
        rows = await conn.fetch(
            """SELECT p.name, l.country, COUNT(*) as cnt
               FROM leads l JOIN personas p ON l.persona_id = p.id
               GROUP BY p.name, l.country"""
        )
        persona_map: dict = {}
        for r in rows:
            name = r["name"]
            if name not in persona_map:
                persona_map[name] = {"name": name, "uk": 0, "usa": 0}
            if r["country"] == "UK":
                persona_map[name]["uk"] = r["cnt"]
            else:
                persona_map[name]["usa"] = r["cnt"]
        stats["personas"] = list(persona_map.values())

        # Tiers
        rows = await conn.fetch(
            "SELECT tier, COUNT(*) as cnt FROM leads WHERE tier IS NOT NULL GROUP BY tier"
        )
        stats["tiers"] = {r["tier"]: r["cnt"] for r in rows}

        # Queue
        rows = await conn.fetch(
            "SELECT channel, COUNT(*) as cnt FROM delivery_queue GROUP BY channel"
        )
        email_count = sum(r["cnt"] for r in rows if r["channel"] == "email")
        linkedin_count = sum(r["cnt"] for r in rows if "linkedin" in r["channel"])
        stats["queue"] = {"email": email_count, "linkedin": linkedin_count}

        # Top lead
        top = await conn.fetchrow(
            """SELECT l.company_name, l.intent_score, p.name as persona_name
               FROM leads l LEFT JOIN personas p ON l.persona_id = p.id
               ORDER BY l.intent_score DESC NULLS LAST LIMIT 1"""
        )
        if top:
            stats["top_lead"] = {
                "company": top["company_name"],
                "score": top["intent_score"],
                "persona": top["persona_name"],
            }

        # Pipeline value estimate
        lead_count = await conn.fetchval(
            "SELECT COUNT(*) FROM leads WHERE tier IN (1, 2, 3)"
        )
        stats["pipeline_value"] = (lead_count or 0) * 78000  # avg deal value

    return stats


async def main():
    parser = argparse.ArgumentParser(description="BRE GTM Engine")
    parser.add_argument("--run", choices=["full", "uk", "usa", "enrich", "score", "outreach", "deliver", "report", "retention"])
    parser.add_argument("--dry-run", action="store_true", help="Use synthetic data, no external APIs")
    parser.add_argument("--country", choices=["UK", "USA"])
    parser.add_argument("--tier", type=int, choices=[1, 2, 3, 4])
    parser.add_argument("--suppress", metavar="EMAIL", help="Add email to suppression list")
    parser.add_argument("--reason", choices=["existing_customer", "opt_out", "gdpr_deletion"],
                       default="opt_out")

    args = parser.parse_args()

    from database.connection import get_pool, close_pool
    pool = await get_pool()
    run_id = uuid4()

    try:
        if args.suppress:
            await suppress_email(pool, args.suppress, args.reason)
            return

        if not args.run and not args.dry_run:
            parser.print_help()
            return

        dry_run = args.dry_run
        run_mode = args.run or "full"

        console.print(f"\n[bold blue]BRE GTM Engine[/bold blue] — Run: {run_mode} | "
                      f"Dry-run: {dry_run} | Run ID: {run_id}\n")

        if run_mode == "full" or run_mode == "uk":
            console.print("[cyan]Ingesting UK signals...[/cyan]")
            count = await run_signals_uk(pool, run_id, dry_run)
            console.print(f"  UK signals: {count}")

        if run_mode == "full" or run_mode == "usa":
            console.print("[cyan]Ingesting USA signals...[/cyan]")
            count = await run_signals_usa(pool, run_id, dry_run)
            console.print(f"  USA signals: {count}")

        if run_mode in ("full", "score"):
            console.print("[cyan]Scoring signals (Pass 1)...[/cyan]")
            count = await run_scoring(pool, run_id)
            console.print(f"  Scored: {count}")

        if run_mode in ("full", "enrich"):
            console.print("[cyan]Enriching leads...[/cyan]")
            count = await run_enrichment(pool, run_id, dry_run)
            console.print(f"  Enriched: {count}")

        if run_mode in ("full",):
            console.print("[cyan]Scoring leads (Pass 2 + Persona matching)...[/cyan]")
            count = await run_post_scoring(pool, run_id)
            console.print(f"  Post-scored: {count}")

        if run_mode in ("full", "outreach"):
            console.print("[cyan]Generating outreach...[/cyan]")
            count = await run_outreach(pool, run_id, dry_run)
            console.print(f"  Outreach generated: {count}")

        if run_mode in ("full", "deliver"):
            console.print("[cyan]Building delivery queue...[/cyan]")
            count = await run_delivery(pool, run_id)
            console.print(f"  Queued: {count}")

        if run_mode in ("full",):
            report = await run_daily_report(pool)
            console.print(f"  Daily report: results/daily_pipeline_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "report":
            report = await run_report(pool)
            console.print(f"  Report: results/performance_report_{datetime.now().strftime('%Y-%m-%d')}.json")

        if run_mode == "retention":
            from compliance.gdpr import check_retention
            async with pool.acquire() as conn:
                flagged = await check_retention(conn)
            console.print(f"  Flagged for retention: {len(flagged)} leads >24 months with no engagement")
            for lead in flagged[:10]:
                console.print(f"    - {lead['company_name']} ({lead['contact_email']})")

        # Show dashboard
        stats = await collect_dashboard_stats(pool)
        dashboard = build_dashboard(stats)
        console.print(dashboard)

    finally:
        await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
```

- [ ] **Step 2: Commit**

```bash
git add agent.py
git commit -m "feat: CLI orchestrator with Rich dashboard, dry-run mode, and all pipeline stages"
```

---

## Task 14: Dry-Run Integration Test

**Files:**
- Create: `tests/test_dry_run.py`

- [ ] **Step 1: Write integration test**

```python
"""Integration test — full dry-run pipeline with synthetic data."""

import json
from pathlib import Path
from uuid import uuid4

import pytest
import pytest_asyncio


@pytest.mark.asyncio
async def test_full_dry_run_pipeline(db_pool):
    """Run the full pipeline with synthetic data and verify outputs."""
    run_id = uuid4()

    # Step 1: Load synthetic signals
    fixtures = json.loads(
        (Path(__file__).parent / "fixtures" / "synthetic_signals.json").read_text()
    )
    assert len(fixtures) == 5

    # Step 2: Insert signals
    from pipeline import SignalRecord, upsert_signals

    signals = [
        SignalRecord(
            country=f["country"], source=f["source"], signal_type=f["signal_type"],
            company_name=f["company_name"], project_name=f.get("project_name"),
            project_size_sqm=f.get("project_size_sqm"), location=f.get("location"),
            postcode=f.get("postcode"), state=f.get("state"),
            contact_name=f.get("contact_name"), contact_title=f.get("contact_title"),
            raw_data=f["raw_data"], run_id=run_id,
        )
        for f in fixtures
    ]
    count = await upsert_signals(db_pool, signals)
    assert count == 5

    # Step 3: Score (Pass 1)
    from pipeline.scorer import score_pre_enrichment, load_scoring_weights

    weights = await load_scoring_weights(db_pool)
    async with db_pool.acquire() as conn:
        rows = await conn.fetch("SELECT * FROM signals WHERE processed = FALSE")
        for row in rows:
            raw = row["raw_data"] if isinstance(row["raw_data"], dict) else json.loads(row["raw_data"])
            score = score_pre_enrichment({"source": row["source"], "raw_data": raw}, weights)
            await conn.execute(
                "UPDATE signals SET pre_enrichment_score = $1, processed = TRUE WHERE id = $2",
                score, row["id"],
            )

    # Verify scoring
    async with db_pool.acquire() as conn:
        scored = await conn.fetch("SELECT * FROM signals WHERE processed = TRUE")
        assert len(scored) == 5
        for s in scored:
            assert s["pre_enrichment_score"] is not None
            assert 0 <= s["pre_enrichment_score"] <= 80

    # Step 4: Enrich (dry-run mock)
    from pipeline.enrichment import run_enrichment
    enriched_count = await run_enrichment(db_pool, run_id, dry_run=True)
    assert enriched_count > 0

    # Step 5: Post-score + persona match
    from pipeline.scorer import score_post_enrichment, compute_tier
    from pipeline.persona_matcher import match_persona

    async with db_pool.acquire() as conn:
        leads = await conn.fetch(
            """SELECT l.*, s.pre_enrichment_score, s.raw_data as srd,
                      s.source as ss, s.country as sc
               FROM leads l JOIN signals s ON l.signal_id = s.id
               WHERE l.intent_score IS NULL"""
        )
        for lead in leads:
            lead_dict = {
                "contact_email": lead["contact_email"],
                "contact_linkedin": lead["contact_linkedin"],
                "contact_title": lead["contact_title"],
            }
            final = score_post_enrichment(lead["pre_enrichment_score"] or 0, lead_dict, weights)
            tier = compute_tier(final)

            raw = lead["srd"] if isinstance(lead["srd"], dict) else json.loads(lead["srd"])
            persona = match_persona(
                {"source": lead["ss"], "country": lead["sc"], "raw_data": raw},
                lead_dict,
            )

            await conn.execute(
                """UPDATE leads SET intent_score=$1, tier=$2, persona_id=$3,
                   persona_confidence=$4, bre_product_fit=$5 WHERE id=$6""",
                final, tier, persona["persona_id"], persona["confidence"],
                persona["product_fit"], lead["id"],
            )

    # Verify leads have scores and personas
    async with db_pool.acquire() as conn:
        leads = await conn.fetch("SELECT * FROM leads WHERE intent_score IS NOT NULL")
        assert len(leads) > 0
        for lead in leads:
            assert lead["tier"] in (1, 2, 3, 4)
            assert lead["persona_id"] in range(1, 8)
            assert lead["intent_score"] >= 0
```

- [ ] **Step 2: Run integration test**

```bash
docker-compose up -d
python -m pytest tests/test_dry_run.py -v
```
Expected: PASS.

- [ ] **Step 3: Commit**

```bash
git add tests/test_dry_run.py
git commit -m "feat: dry-run integration test covering full pipeline with synthetic fixtures"
```

---

## Task 15: Documentation

**Files:**
- Create: `ARCHITECTURE.md`
- Create: `README.md`

- [ ] **Step 1: Create ARCHITECTURE.md**

Full system design document covering:
- ASCII pipeline diagram
- Why each signal source was chosen
- GDPR/CAN-SPAM compliance architecture
- UK vs USA market differences
- Two-pass scoring design rationale
- Scaling considerations
- Integration guide (Salesforce/HubSpot webhook)
- How to add new signal sources

- [ ] **Step 2: Create README.md**

Opening line: "A production-grade GTM intelligence engine for BRE Group — targeting the £50B+ global green building certification market across UK and USA."

Sections: The intelligence problem, 10 signal sources, 7 buyer personas, intent scoring, compliance, how to run (dry-run + production), expected output sample.

- [ ] **Step 3: Commit**

```bash
git add ARCHITECTURE.md README.md
git commit -m "docs: architecture design document and README with full system documentation"
```

---

## Task 16: Final Verification

- [ ] **Step 1: Run all tests**

```bash
docker-compose up -d
python -m pytest tests/ -v --tb=short
```
Expected: All tests pass.

- [ ] **Step 2: Run dry-run end-to-end**

```bash
python3 agent.py --dry-run
```
Expected: Full pipeline runs, dashboard displays, daily report generated in `results/`.

- [ ] **Step 3: Verify report output**

```bash
cat results/daily_pipeline_$(date +%Y-%m-%d).json | python3 -m json.tool | head -50
```
Expected: JSON with lead cards, outreach messages, compliance info.

- [ ] **Step 4: Final commit**

```bash
git log --oneline
```
Verify all commits are clean and sequential.
