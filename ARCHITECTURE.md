# BRE GTM Engine — Architecture

## Pipeline Overview

```
                        ┌─────────────────────────────────────────────┐
                        │            BRE GTM Engine Pipeline           │
                        └─────────────────────────────────────────────┘

  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────┐
  │  SIGNAL  │───▶│  SCORE   │───▶│  ENRICH  │───▶│ RE-SCORE │───▶│ PERSONA  │───▶│ OUTREACH │───▶│ DELIVER  │
  │  INGEST  │    │ (Pass 1) │    │  LEADS   │    │ (Pass 2) │    │  MATCH   │    │ GENERATE │    │  QUEUE   │
  └──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘    └──────────┘
       │               │               │               │               │               │               │
  10 sources      3 dimensions    Apollo/CH/LI    +Dim 4 (enrich)  7 personas    Claude API      Timezone
  UK+USA scrape   0-80 pts        Contact data    0-100 final      Keyword+rule  model routing   Suppression
  SerpAPI/HTTP    Source weight    Company data    Tier assignment  Confidence    3-touch email   Compliance
                  Keyword match   BREEAM/LEED     Weight loading   Product fit   LinkedIn msg    Priority
                                                                                                  │
                                                                                           ┌──────────┐
                                                                                           │  REPORT  │
                                                                                           │ Feedback │
                                                                                           └──────────┘
```

## Signal Sources (10 Total)

### UK Sources (5)

| # | Source | Function | Why |
|---|--------|----------|-----|
| 1 | UK Planning Applications | `fetch_planning_applications()` | Direct indicator of new construction requiring BREEAM — local planning authorities increasingly mandate BREEAM as a planning condition |
| 2 | Companies House Filings | `fetch_companies_house()` | Identifies newly incorporated property/construction companies and significant financial events (capital raises) that signal upcoming projects |
| 3 | UK Government Contracts | `fetch_gov_contracts()` | Public sector projects >£2M are mandated to achieve BREEAM — guaranteed demand signal |
| 4 | UK Green Finance | `fetch_green_finance_uk()` | Green bonds and sustainability-linked loans include ESG covenants that require certification — high-intent signal |
| 5 | LinkedIn UK Sustainability | `fetch_linkedin_uk()` | Hiring sustainability managers/directors signals organizational commitment to green building credentials |

### USA Sources (5)

| # | Source | Function | Why |
|---|--------|----------|-----|
| 6 | US Building Permits | `fetch_building_permits()` | Large commercial permits in BREEAM-growth markets indicate projects that could adopt BREEAM USA |
| 7 | SEC EDGAR ESG Filings | `fetch_sec_edgar()` | Public company ESG commitments create board-level accountability for green building certification |
| 8 | LEED Project Registry | `fetch_leed_projects()` | Companies already invested in LEED are prime candidates for BREEAM dual-certification or switching |
| 9 | USA Green Finance | `fetch_green_finance_usa()` | Same logic as UK — green finance covenants requiring certification |
| 10 | LinkedIn USA Sustainability | `fetch_linkedin_usa()` | Same logic as UK — sustainability hiring signals |

## Two-Pass Scoring Design

### Why Two Passes?

The enrichment-scoring dependency creates a chicken-and-egg problem: you want to score leads to prioritize enrichment (which costs API credits), but enrichment data improves scoring accuracy.

**Solution: Two-pass scoring.**

### Pass 1: Pre-Enrichment (0-80 points)

Scored using only signal data (no enrichment required):

| Dimension | Max Points | What It Measures |
|-----------|-----------|-----------------|
| D1: Source Relevance | 25 | How predictive the signal source is for BREEAM/LEED demand |
| D2: Project Scale | 25 | Size and value indicators from the raw signal |
| D3: Keyword Intent | 30 | Presence of high-intent keywords (e.g., "BREEAM", "green bond", "sustainability") |

Only signals scoring >40 in Pass 1 proceed to enrichment (saving API credits on low-quality signals).

### Pass 2: Post-Enrichment (0-100 points)

Adds a fourth dimension using enrichment data:

| Dimension | Max Points | What It Measures |
|-----------|-----------|-----------------|
| D4: Contact Quality | 20 | Whether we found a verified email, LinkedIn profile, and relevant job title |

Final score = Pass 1 score + D4 score (capped at 100).

### Tier Assignment

| Tier | Score Range | Action |
|------|-------------|--------|
| T1 — Hot | 70-100 | Immediate outreach, all channels |
| T2 — Warm | 50-69 | Outreach within 48h, email + LinkedIn |
| T3 — Nurture | 30-49 | Add to nurture sequence |
| T4 — Monitor | 0-29 | Track for future signals |

## 7 Buyer Personas

| # | Persona | Key Signal | BRE Product Fit |
|---|---------|-----------|----------------|
| 1 | The Green Finance Borrower | Green bond/SLL with ESG covenant | BREEAM New Construction |
| 2 | The Planning Permission Pursuer | Active planning application with LPA requirement | BREEAM New Construction |
| 3 | The ESG Report Builder | Published ESG/sustainability report | BREEAM In-Use |
| 4 | The LEED Switcher | Currently LEED, expanding to UK/EU | BREEAM New Construction |
| 5 | The Asset Value Maximizer | REIT/fund seeking portfolio certification | BREEAM In-Use |
| 6 | The Public Sector Complier | Government/NHS with mandatory requirements | BREEAM Academy |
| 7 | The Industrial ESG Pioneer | Industrial/logistics with ESG-conscious tenants | BREEAM New Construction |

Each persona has:
- **Signal keywords** for matching
- **Pain points** for outreach messaging
- **BRE product fit** for recommendation
- **Statistics** for credibility in outreach

## Compliance Architecture

### GDPR (UK/EU)

The engine processes business contact data under **Legitimate Interest** (Article 6(1)(f) GDPR), not consent.

Key safeguards:
- **Legitimate Interest Assessment (LIA)** pre-filed in `compliance/legitimate_interest_assessment.md`
- **Right to opt-out**: `--suppress email --reason opt_out` adds to suppression list
- **Data retention**: `--run retention` flags leads >24 months with no engagement
- **Subject Access Requests**: `process_sar()` generates full data export
- **Privacy footer**: Automatically appended to all UK outreach emails
- **Suppression check**: Every delivery queue build checks against suppression list

### CAN-SPAM (USA)

- **Physical address** included in all USA outreach (from `CANSPAM_PHYSICAL_ADDRESS` env var)
- **Opt-out footer** with unsubscribe mechanism in every email
- **Subject line validation**: No deceptive subjects (checked before queue)
- **From address validation**: Must be real, monitored address

### Implementation

```
compliance/
├── gdpr.py          # LIA, opt-out, retention, SAR, privacy footer
├── canspam.py       # Email validation, opt-out footer, subject check
└── legitimate_interest_assessment.md
```

Both compliance modules are called during delivery queue building. The `run_delivery_queue()` function checks country and applies the appropriate compliance rules.

## UK vs USA Market Differences

| Aspect | UK | USA |
|--------|----|----|
| Primary certification | BREEAM | BREEAM USA (growing) + LEED (incumbent) |
| Regulatory driver | Planning authorities mandate BREEAM | Voluntary, market-driven |
| Public sector | Mandatory >£2M projects | GSA green building requirements |
| Key persona | Planning Permission Pursuer | LEED Switcher, Industrial ESG Pioneer |
| Compliance | GDPR (Legitimate Interest) | CAN-SPAM |
| Timezone | GMT/BST | EST/CST/MST/PST |
| Outreach tone | Formal, regulatory-focused | ROI-focused, competitive advantage |
| Data sources | Planning Portal, Companies House, Contracts Finder | Building permits, SEC EDGAR, LEED registry |

## Scaling Considerations

### Current Architecture (Single-Node)

- **Database**: PostgreSQL 16 with connection pool (5-20 connections)
- **HTTP**: Async httpx with rate limiting semaphores per API
- **Processing**: Sequential pipeline stages, async within each stage
- **Storage**: All state in PostgreSQL, reports to filesystem

### Scaling Path

1. **Horizontal signal ingestion**: Each source is independent — can run in parallel workers
2. **Enrichment batching**: Apollo/LinkedIn have batch APIs — batch enrichment requests
3. **Queue-based architecture**: Replace direct pipeline with Redis/RabbitMQ task queue
4. **Read replicas**: PostgreSQL read replicas for dashboard/reporting
5. **Caching**: Redis cache for enrichment data (TTL: 30 days)
6. **Rate limit pooling**: Multiple API keys with round-robin distribution

### Performance Targets

| Metric | Current | Scaled |
|--------|---------|--------|
| Signals/day | ~500 | ~10,000 |
| Enrichment/day | ~200 (API limits) | ~2,000 (batch + multi-key) |
| Outreach/day | ~100 (Claude API) | ~1,000 (model routing) |
| End-to-end latency | ~15 min | ~5 min |

## Adding New Signal Sources

To add a new signal source:

### 1. Define the source

Add the source name to `signal_source_enum` in `database/schema.sql`:

```sql
ALTER TYPE signal_source_enum ADD VALUE 'new_source';
```

### 2. Implement the scraper

Create a new async function in `pipeline/signals_uk.py` or `pipeline/signals_usa.py`:

```python
async def fetch_new_source(run_id: UUID) -> list[SignalRecord]:
    """Fetch signals from New Source."""
    from pipeline import SignalRecord
    from pipeline.http_client import get_client

    client = await get_client()
    # ... scrape/API call logic ...

    return [
        SignalRecord(
            country="UK",
            source="new_source",
            signal_type="description",
            company_name=item["company"],
            raw_data=item,
            run_id=run_id,
        )
        for item in results
    ]
```

### 3. Register in fetch_all

Add to `fetch_all_uk()` or `fetch_all_usa()`:

```python
async def fetch_all_uk(run_id):
    results = await asyncio.gather(
        # ... existing sources ...
        fetch_new_source(run_id),
    )
    return [s for batch in results for s in batch]
```

### 4. Add scoring keywords

Update keyword lists in `pipeline/scorer.py` to recognize signals from the new source.

### 5. Add persona matching

Update persona keyword lists in the database (`personas` table) if the new source maps to specific personas.

### 6. Add synthetic fixture

Add a test fixture entry to `tests/fixtures/synthetic_signals.json` for the new source.

### 7. Test

```bash
python3 -m pytest tests/ -v
python3 agent.py --dry-run
```
