# BRE GTM Engine — Design Specification

A production-grade B2B GTM intelligence engine for BRE Group (bregroup.com), targeting UK and USA markets for BREEAM certification, sustainability software, training, and consulting sales.

## Context

BRE Group sells BREEAM certification (£10K–£100K+ per project), SmartWaste software, BRE Academy training, and consulting. Target deal: large developers, infrastructure firms, real estate funds pursuing green certification for ESG compliance, green finance, and asset value enhancement. Sales cycle: 3–12 months, high value, deep engagement on few leads.

**ICP:**
- UK: Property developers filing large planning applications, infrastructure firms bidding on public contracts, real estate funds with ESG mandates, housing associations
- USA: Industrial/logistics developers, commercial real estate firms pursuing ESG differentiation, companies losing to LEED (switching opportunity)

**Buyer titles:** Sustainability Director, ESG Manager, Head of Sustainability, Project Director, Development Director, Head of Planning

## Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Deployment mode | Production-ready, all APIs live | Client requirement |
| Database | Local PostgreSQL via Docker Compose, Supabase-compatible schema | Phased — migrate to Supabase later |
| Email delivery | Manual — generate queue, sales team sends | Phase 1, direct send later |
| Claude model routing | Sonnet for Tier 2-3, Opus for Tier 1 | Cost-optimize while keeping quality on high-value leads |
| Pipeline execution | On-demand CLI only | No scheduler needed |
| Architecture | Modular pipeline with shared DB state | Each stage independently runnable, communicates via PostgreSQL |

## Project Structure

```
bre-gtm-engine/
├── agent.py                    # Master CLI orchestrator
├── docker-compose.yml          # PostgreSQL 16
├── requirements.txt
├── .env.example                # All API keys documented
├── pipeline/
│   ├── __init__.py
│   ├── signals_uk.py           # 5 UK signal sources
│   ├── signals_usa.py          # 5 USA signal sources
│   ├── enrichment.py           # Apollo, Companies House, LinkedIn, BREEAM assessor
│   ├── scorer.py               # Intent scoring 0-100
│   ├── persona_matcher.py      # 7 buyer personas
│   ├── outreach_generator.py   # Claude API personalized outreach
│   ├── delivery.py             # Queue formatter for manual send
│   └── feedback_loop.py        # Performance tracking & recalibration
├── database/
│   ├── schema.sql              # Full schema with indexes, triggers, seed data
│   └── connection.py           # Async PostgreSQL connection pool (asyncpg)
├── compliance/
│   ├── gdpr.py                 # GDPR handlers
│   ├── canspam.py              # CAN-SPAM validators
│   └── legitimate_interest_assessment.md
├── tests/
│   ├── test_scorer.py
│   ├── test_persona_matcher.py
│   ├── test_compliance.py
│   ├── test_enrichment.py
│   ├── test_outreach.py
│   ├── test_delivery.py
│   ├── test_dry_run.py
│   └── fixtures/
│       └── synthetic_signals.json
├── results/                    # Generated JSON reports
├── ARCHITECTURE.md
└── README.md
```

**Key libraries:**
- `asyncpg` — async PostgreSQL connection pool
- `httpx` — async HTTP client with retry/backoff
- `anthropic` — Claude API for outreach generation
- `beautifulsoup4` — HTML parsing for scraped sources
- `rich` — terminal dashboard
- `python-dotenv` — env var management
- `numpy` — scoring calculations

## Database Schema

### Design Principles

- **Idempotency:** Every pipeline stage must be restartable. The `processed` and `enriched` boolean flags on signals are the resumption mechanism — if a stage crashes mid-run, re-running it picks up where it left off by querying for unprocessed/unenriched records.
- **Connection pool:** asyncpg pool sized min=5, max=20 to accommodate concurrent signal sources + enrichment.
- **Units:** All area values stored in square metres. USA sources reporting sqft are converted at ingestion (÷ 10.764).

### signals

Single unified signals table with a `country` discriminator column. Avoids polymorphic FK issues.

| Column | Type | Notes |
|--------|------|-------|
| id | UUID PK | Default gen_random_uuid() |
| country | enum (UK/USA) | NOT NULL |
| source | enum | UK: planning/companies_house/contracts/green_finance/linkedin. USA: permits/sec_edgar/leed/green_finance/linkedin |
| signal_type | text | Freeform descriptor |
| company_name | text | NOT NULL |
| project_name | text | |
| project_size_sqm | numeric | Nullable. USA values converted from sqft at ingestion |
| location | text | |
| postcode | text | UK signals |
| state | text | USA signals |
| contact_name | text | |
| contact_title | text | |
| pre_enrichment_score | int | 0-80, from dimensions 1/2/3/5 only |
| intent_score | int | 0-100, full score set after enrichment adds dimension 4 |
| raw_data | JSONB | Full source payload |
| created_at | timestamptz | Default now() |
| updated_at | timestamptz | Trigger-maintained |
| processed | bool | Default false, set true after pre-enrichment scoring |
| enriched | bool | Default false, set true after enrichment |
| run_id | UUID | Pipeline execution ID for auditability |

Indexes: `country`, `source`, `company_name`, `intent_score`, `created_at`, `processed`.
Upsert key: `(source, company_name, project_name)` via unique constraint.

### leads

Enriched, scored, persona-matched leads.

| Column | Type | Notes |
|--------|------|-------|
| id | UUID PK | |
| signal_id | UUID FK → signals | Direct FK, single table now |
| company_name | text | NOT NULL |
| company_size | text | |
| company_revenue_est | text | |
| contact_name | text | |
| contact_title | text | |
| contact_email | text | |
| contact_linkedin | text | |
| contact_phone | text | |
| location | text | |
| country | enum (UK/USA) | |
| breeam_status | enum | assessor/registered/certified/none |
| leed_status | enum | registered/certified/none |
| project_details | JSONB | |
| intent_score | int | 0-100 |
| enrichment_score | int | 0-100 |
| tier | int | 1-4, computed from intent_score |
| persona_id | int FK → personas | |
| persona_confidence | float | 0.0-1.0 |
| bre_product_fit | text[] | Array — leads can fit multiple products, ordered by relevance |
| run_id | UUID | Pipeline execution ID |
| created_at | timestamptz | |
| updated_at | timestamptz | |

Indexes: `intent_score`, `tier`, `persona_id`, `country`.

### personas

7 pre-seeded rows, read-only reference.

| Column | Type |
|--------|------|
| id | int PK |
| name | text |
| description | text |
| signals_keywords | text[] |
| pain_points | text[] |
| bre_product_fit | text |
| message_angle | text |
| statistics | JSONB |

### outreach

Generated messages per lead.

| Column | Type |
|--------|------|
| id | UUID PK |
| lead_id | UUID FK → leads |
| persona_id | int FK → personas |
| model_used | text | Full API model ID: claude-opus-4-6 or claude-sonnet-4-6 |
| email_subject | text |
| email_touch_1 | text |
| email_touch_2 | text |
| email_touch_3 | text |
| linkedin_connect | text |
| linkedin_inmail | text |
| generated_at | timestamptz |
| sent_at | timestamptz |
| opened_at | timestamptz |
| replied_at | timestamptz |
| meeting_booked_at | timestamptz |

### delivery_queue

Formatted for manual send by sales team.

| Column | Type |
|--------|------|
| id | UUID PK |
| lead_id | UUID FK → leads |
| outreach_id | UUID FK → outreach | Traces which specific outreach record this entry came from |
| channel | enum (email/linkedin_connect/linkedin_inmail) |
| subject | text |
| message | text |
| scheduled_at | timestamptz |
| timezone | text |
| status | enum (queued/sent/delivered/bounced/replied) |
| priority | int (1-4) |
| compliance_basis | enum (legitimate_interest/consent) |
| country | enum (UK/USA) |

### performance_metrics

Feedback loop aggregates.

| Column | Type |
|--------|------|
| id | serial PK |
| metric_type | text |
| dimension | text |
| value | numeric |
| sample_size | int |
| period_start | timestamptz |
| period_end | timestamptz |
| created_at | timestamptz |

### suppression_list

Existing customers, opt-outs, GDPR deletions.

| Column | Type |
|--------|------|
| id | UUID PK |
| email | text UNIQUE |
| company_name | text |
| reason | enum (existing_customer/opt_out/gdpr_deletion) |
| added_at | timestamptz |
| added_by | text |

## Signal Ingestion

Each signal source is an async function returning `SignalRecord` dataclass instances. All sources share:
- `httpx.AsyncClient` with exponential backoff retry (3 attempts: 1s, 2s, 4s)
- ScraperAPI wrapper for JS-rendered pages
- SerpAPI wrapper for news/search queries
- Uniform `SignalRecord` shape for DB upserts

### UK Sources

| # | Source | Method | Key Fields |
|---|--------|--------|------------|
| 1 | UK Planning Portal + local authority portals (London, Manchester, Birmingham, Leeds) | ScraperAPI → BeautifulSoup | applicant, agent, project desc, size, location, planning ref |
| 2 | Companies House API | REST API (free, key required), 600 req/5min | company name, directors, SIC codes (41100, 41201, 68100, 68209), incorporation date, charges |
| 3 | Contracts Finder UK | gov.uk REST API (free, no key) | buyer, contract title, value, deadline, CPV codes. Keywords: sustainable, BREEAM, green, EPC, net zero, carbon, environmental assessment |
| 4 | Green Finance/ESG News | SerpAPI Google News | company, announcement type, project details. Queries: "green bond UK property", "sustainability-linked loan real estate UK", etc. |
| 5 | LinkedIn Jobs UK | ScraperAPI → parse | company, job title, location, posted date. Queries: "Sustainability Manager property developer", "ESG Manager real estate UK", etc. |

### USA Sources

| # | Source | Method | Key Fields |
|---|--------|--------|------------|
| 1 | Building Permits (Census Bureau + city portals: NYC, LA, Chicago, Houston, Atlanta) | Census API + ScraperAPI | permit holder, contractor, location, value, building type, sqft. Filter: commercial >$5M, industrial/logistics, multi-family >50 units |
| 2 | SEC EDGAR | EFTS full-text search (free, 10 req/sec) | company, CIK, ticker, filing date, excerpt. Search 10-K/10-Q for LEED, sustainability certification, green building, ESG real estate, BREEAM |
| 3 | LEED Project Database | ScraperAPI → parse usgbc.org/projects | project name, owner, location, certification level, registration date |
| 4 | Green Finance News | SerpAPI Google News | company, announcement, project details |
| 5 | LinkedIn Jobs USA | ScraperAPI → parse | company, job title, location |

**Concurrency:** All 5 sources per country run concurrently via `asyncio.gather()`. Each source handles its own pagination internally.

**Rate limits:**
- ScraperAPI: semaphore of 5 concurrent requests (standard plan limit), 100ms spacing
- SerpAPI: semaphore of 1 (serial), 1s spacing. Basic plans allow 100 searches/month — budget accordingly across signal sources
- Companies House: 600 req/5min (tracked via sliding window)
- SEC EDGAR: 10 req/sec
- All others (Contracts Finder, Census Bureau): reasonable use, 500ms spacing

**Deduplication:** Upsert on `(source, company_name, project_name)` unique constraint.

## Enrichment Pipeline

Runs on signals where `processed = true` and `pre_enrichment_score > 40` (i.e., scoring >40 on dimensions 1/2/3/5 out of max 80).

### Enrichment Sources

| Source | Input | Output | Applies To |
|--------|-------|--------|------------|
| Apollo.io | company name + target titles | name, email, LinkedIn URL, phone, company size, revenue, tech stack | UK + USA |
| Companies House API | company name | directors, appointment dates, filing history, mortgage charges | UK only |
| LinkedIn Company | company name via ScraperAPI | company size, industry, recent posts, ESG role holders | UK + USA |
| BREEAM Assessor DB | company name via ScraperAPI on breeam.com/find-an-assessor | has licensed assessor (bool), assessor count | UK + USA |

### Flow Per Signal

1. Query all applicable enrichment sources concurrently
2. Merge results — Apollo contact takes priority, Companies House directors as fallback for UK
3. Determine `breeam_status` from assessor DB
4. Determine `leed_status` from SEC EDGAR signal data or LEED DB cross-reference
5. Calculate `enrichment_score` (0-100): email found +30, phone +10, LinkedIn +15, company size +10, revenue +10, BREEAM status +15, multiple contacts +10
6. Upsert into `leads` table
7. Mark original signal as `enriched = true`

### Apollo.io Specifics

- Search by company domain first, fall back to company name
- Target titles in priority order: Sustainability Director → ESG Manager → Head of Sustainability → Project Director → Development Director → Head of Planning → Environmental Manager → CSO
- First match with direct email = primary contact; others stored in `project_details` JSONB
- Rate limiting: semaphore (max 5 concurrent), 200ms minimum spacing

## Intent Scoring — Two-Pass Design

Scoring uses a two-pass approach to resolve the circular dependency between scoring and enrichment:

**Pass 1 (pre-enrichment):** Runs on signals where `processed = false`. Scores dimensions 1, 2, 3, 5 only (max 80 points). Stores result in `pre_enrichment_score`. Sets `processed = true`. Signals scoring >40 on these 4 dimensions proceed to enrichment.

**Pass 2 (post-enrichment):** After enrichment completes, Dimension 4 (Decision Maker Reachability) is scored using enriched contact data. Final `intent_score` = pre_enrichment_score + dimension_4_score. Tier assignment uses the final score.

Pure functions, no API calls — fully unit-testable.

### Dimensions (each 0-20, total 0-100)

**1. Project Signal Strength:**
- Active planning application >5000 sqm: 20
- Active planning application 1000-5000 sqm: 15
- Building permit >£5M/$5M: 18
- Companies House new incorporation + SIC 411xx: 12
- Job posting for sustainability role: 10
- General ESG news mention: 5

**2. ESG Mandate Signal:**
- Green finance raised (bond/loan with ESG clause): 20
- Public net zero commitment with deadline: 18
- Investor/board ESG pressure evident: 15
- ESG report published: 10
- No ESG signals: 0

**3. Competitor Awareness:**
- Currently using LEED → switching opportunity: 20
- Mentions "sustainability certification" without specifying: 15
- No competitor mention: 5

**4. Decision Maker Reachability:**
- Direct email found for Sustainability Director: 20
- LinkedIn URL found for decision maker: 15
- Company email domain only: 8
- No contact found: 0

**5. Project Scale / Deal Value:**
- Project >£50M/$50M: 20
- Project £10M-£50M/$10M-$50M: 15
- Project £2M-£10M: 10
- Project <£2M: 5

### Tiers

| Score | Tier | Action |
|-------|------|--------|
| 80-100 | Tier 1 | Same-day outreach, personal email |
| 60-79 | Tier 2 | Outreach within 48 hours |
| 40-59 | Tier 3 | LinkedIn connection + nurture sequence |
| 0-39 | Tier 4 (Monitor) | Watch for upgrade signals |

## 7 Buyer Personas

### Persona 1: The Green Finance Borrower
- **Signals:** Raised sustainability-linked loan or green bond, ESG covenant in financing, investor ESG requirements
- **Pain:** Must certify to comply with loan covenants or face margin step-up
- **BRE angle:** BREEAM as fastest path to certification satisfying major green finance frameworks
- **Best offer:** BREEAM New Construction or In-Use + fast track assessment timeline
- **Product fit:** breeam_new or breeam_inuse

### Persona 2: The Planning Permission Pursuer
- **Signals:** Active planning application, LPA requiring sustainability credentials
- **Pain:** Local authority requiring BREEAM as planning condition (common UK: many LPAs mandate Excellent/Very Good)
- **BRE angle:** BREEAM is the only certification most UK LPAs accept as planning condition
- **Best offer:** Immediate BREEAM registration + assessor referral
- **Product fit:** breeam_new

### Persona 3: The ESG Report Builder
- **Signals:** Published ESG/sustainability report, net zero commitment, TCFD disclosure
- **Pain:** Needs third-party verified data, investors demanding credible certification
- **BRE angle:** BREEAM provides independent verification recognized by GRESB, UNPRI, EU Taxonomy
- **Best offer:** BREEAM In-Use for existing portfolio
- **Product fit:** breeam_inuse

### Persona 4: The LEED Switcher (USA primarily)
- **Signals:** Currently LEED certified/registered, expanding to UK/EU, frustrated with LEED
- **Pain:** LEED not recognized in UK planning, needs UK-compatible certification
- **BRE angle:** BREEAM global recognition, mandatory for many UK/EU planning applications
- **Best offer:** BREEAM International / dual certification pathway
- **Product fit:** breeam_new

### Persona 5: The Asset Value Maximizer
- **Signals:** Real estate fund or REIT, portfolio of commercial assets, refinancing/selling
- **Pain:** Uncertified assets trading at discount (3-12% rental premium, 8-10% sale premium for BREEAM)
- **BRE angle:** ROI case — certification cost vs. asset value uplift
- **Best offer:** BREEAM In-Use bulk portfolio assessment
- **Product fit:** breeam_inuse

### Persona 6: The Public Sector Complier
- **Signals:** Government body, housing association, NHS trust, found on Contracts Finder
- **Pain:** Government mandates BREEAM (HM Treasury Green Book, NHS requirements, Homes England)
- **BRE angle:** Compliance is not optional, BREEAM is mandated
- **Best offer:** Public sector scheme + BRE Academy training
- **Product fit:** academy

### Persona 7: The Industrial ESG Pioneer (USA growth market)
- **Signals:** Industrial/logistics developer, US permit for warehouse/distribution centre, ESG in filings
- **Pain:** Tenants (Amazon, DHL, major 3PLs) demanding sustainability in triple-net leases
- **BRE angle:** BREEAM USA fastest-growing in US industrial — tenant demand driver
- **Best offer:** BREEAM USA New Construction + tenant communication materials
- **Product fit:** breeam_new

### Matching Logic

Each persona has a `match()` function returning confidence 0.0-1.0 based on keyword matches in `raw_data`, `source` type, `breeam_status`, `leed_status`, and `country`. Highest confidence match becomes primary `persona_id`. Below 0.3 confidence for all → flagged for manual review.

## Outreach Generation

### Model Routing
- Tier 1 (80-100) → `claude-opus-4-6`
- Tier 2-3 (40-79) → `claude-sonnet-4-6`

### System Prompt

BRE Group senior BD manager persona with baked-in BREEAM statistics:
- 3-12% rental premium for BREEAM certified buildings
- 8-10% sale price premium
- 600,000+ registered buildings globally
- BREEAM mandatory for >£2M public sector projects UK
- North America certifications grew 90%+ in 2025
- BREEAM accepted by GRESB, UNPRI, EU Taxonomy

### Output Per Lead (structured JSON)
1. `email_subject` — under 60 chars, specific to trigger
2. `email_touch_1` — first touch, under 150 words
3. `email_touch_2` — day 5 follow-up, different angle, under 100 words
4. `email_touch_3` — day 14, value-add final, under 100 words
5. `linkedin_connect` — under 300 chars
6. `linkedin_inmail` — under 400 chars

### Personalization Rules
- Planning application → include planning reference number and local authority
- LEED certified → acknowledge commitment, position BREEAM as complementary
- Green finance → mention specific facility/lender
- Public sector → cite specific government mandate
- UK leads → UK English, USA leads → American English
- Never mention competitors negatively
- Always end with low-friction CTA (15-min call)

### Validation
- Word/char count checks on all fields
- No competitor negativity check
- CTA presence check
- Retry once with feedback if validation fails

### Concurrency
- Max 5 concurrent Claude API calls (semaphore)
- Opus calls sequential for rate limit safety
- Cost: ~$0.02/Sonnet lead, ~$0.15/Opus lead

## Delivery Queue

Manual-send formatter. For each outreach record:

1. Check against `suppression_list` — skip if suppressed
2. Run compliance validators (GDPR for UK, CAN-SPAM for USA)
3. Create `delivery_queue` entries per channel
4. Touch 2/3 queued with `scheduled_at` offsets (day 5, day 14)
5. Timezone-aware scheduling: UK → Europe/London, USA → resolved from state+city using a built-in mapping (e.g., `US_TIMEZONE_MAP`). For ambiguous states spanning multiple zones (Indiana, Oregon, etc.), default to Eastern
6. Priority from tier number

### Output

`results/daily_pipeline_[date].json` — human-readable export:
- Lead card: company, contact, project, score, persona, tier
- Outreach: subject, email body, LinkedIn message
- Compliance: basis documented, footer included
- Suggested send time

### Suppression Management

CLI: `python3 agent.py --suppress email@x.com --reason existing_customer`

## Compliance

### GDPR (UK/EU leads) — `compliance/gdpr.py`
- `generate_lia()` — legitimate interest assessment for BRE Group
- `handle_opt_out(email)` — immediate suppression list add
- `check_retention(days=730)` — flag/delete leads >24 months with no engagement
- `handle_sar(email)` — export all data for email as JSON
- `privacy_notice_footer()` — text for UK/EU email footers

### CAN-SPAM (USA leads) — `compliance/canspam.py`
- `validate_email(subject, body, physical_address)` — requirement checks
- `opt_out_footer(unsubscribe_url)` — opt-out mechanism text
- `check_subject_deceptive(subject, body)` — heuristic check

### Pre-filled Document
- `compliance/legitimate_interest_assessment.md` — BRE Group specific LIA

## Feedback Loop

Pure SQL aggregation from `outreach` and `delivery_queue` tables.

### Metrics
- Reply rate by: persona, signal source, outreach touch, country
- Meeting booked rate by: persona, signal source
- Best performing: subject lines, trigger references

### Recalibration

**Weight storage:** Recalibrated weights are stored in `performance_metrics` with `metric_type = 'scoring_weight'` and `dimension` = the signal source name. The `value` column holds the weight multiplier (default 1.0). Format:
- `metric_type='scoring_weight', dimension='planning', value=1.2` → planning signals score 20% higher
- `metric_type='persona_confidence_baseline', dimension='green_finance_borrower', value=0.85`

**Scorer integration:** At startup, the scorer queries `performance_metrics` for the latest `scoring_weight` rows. If none exist, it falls back to hardcoded defaults (all 1.0). Weights are applied as multipliers to each dimension's raw score before summing.

**Triggers:**
- After 50 replies: recalculate intent score weights by comparing reply rates across signal sources
- After 20 meetings booked: update persona confidence baselines by comparing meeting rates across personas

### Output
`results/performance_report_[date].json`

## CLI Orchestrator

```
python3 agent.py --run full              # All stages sequentially
python3 agent.py --run uk                # UK signals only
python3 agent.py --run usa               # USA signals only
python3 agent.py --run enrich            # Enrich signals with pre_enrichment_score >40
python3 agent.py --run score             # Score unprocessed signals
python3 agent.py --run outreach          # Generate outreach for enriched leads
python3 agent.py --run report            # Performance report
python3 agent.py --dry-run               # Synthetic pipeline, no API calls
python3 agent.py --country UK --tier 1   # Filter by country and tier
python3 agent.py --suppress email@x.com --reason opt_out
```

### Dry-Run Mode

`--dry-run` runs the full pipeline end-to-end with no external API calls:
- **Database:** Writes to the real local PostgreSQL (same schema). No rollback — allows inspection of results. Run `--dry-run` on a fresh DB or use a separate `DATABASE_URL` if desired.
- **Synthetic data:** 5 pre-defined fixture signals (stored in `tests/fixtures/synthetic_signals.json`): 1 UK planning application, 1 UK Contracts Finder tender, 1 USA building permit, 1 USA SEC EDGAR filing, 1 USA LEED project. Each fixture has realistic `raw_data` JSONB.
- **Stages:** All stages run — scoring, enrichment (returns mock data without HTTP calls), persona matching, outreach generation (uses Claude API if `ANTHROPIC_API_KEY` is set, otherwise returns template placeholders), delivery queue formatting.
- **Purpose:** Validate the full pipeline flow, DB schema, and output format without spending API credits on signal sources.

### Rich Dashboard

Real-time display during pipeline runs showing:
- Signal count by source (UK vs USA)
- Persona distribution by country
- Tier breakdown
- Queue by channel
- Top lead of the day (highest score)
- Pipeline value estimate (leads x avg deal value)

## API Keys Required

| API | Env Var | Notes |
|-----|---------|-------|
| SerpAPI | SERP_API_KEY | Google News searches |
| ScraperAPI | SCRAPER_API_KEY | JS-rendered page scraping |
| Apollo.io | APOLLO_API_KEY | Contact enrichment |
| Anthropic | ANTHROPIC_API_KEY | Claude outreach generation |
| Companies House | COMPANIES_HOUSE_API_KEY | Free UK gov API |
| PostgreSQL | DATABASE_URL | Local Docker instance |

Free APIs (no key): Contracts Finder UK, US Census Bureau, SEC EDGAR.

## Testing

- `tests/test_scorer.py` — unit tests for all 5 scoring dimensions with known inputs/outputs, two-pass scoring logic, weight recalibration integration
- `tests/test_persona_matcher.py` — 7 tests (one per persona) verifying correct match on characteristic signals, plus edge cases: low-confidence (below 0.3), multi-persona matches
- `tests/test_compliance.py` — GDPR opt-out flow, suppression list checks, CAN-SPAM validation, retention policy, SAR export
- `tests/test_enrichment.py` — enrichment merge logic with mocked HTTP responses, Apollo priority over Companies House, enrichment score calculation
- `tests/test_outreach.py` — outreach validation (word counts, char limits, CTA presence, no competitor negativity)
- `tests/test_delivery.py` — delivery queue scheduling, timezone resolution, suppression filtering, deduplication
- `tests/test_dry_run.py` — full pipeline integration test using synthetic fixtures, no external API calls
- `tests/fixtures/synthetic_signals.json` — 5 pre-defined realistic signal fixtures for dry-run and integration tests
