# Job Hunting Data Pipeline

A Data Engineering portfolio project — and a real job search tool — that scrapes Vietnamese IT job sites daily, stores raw data in PostgreSQL, transforms it with dbt, and serves an analytics dashboard in Streamlit.

## Architecture

```
TopDev (Next.js RSC)          ITviec / VietnamWorks
     │                         (external data service, consumed via API)
     │ HTTP + regex             │
     ▼                          ▼
┌──────────────┐    ┌──────────────────────┐
│ topdev.py    │    │ itviec.py            │
│ RSC parser   │    │ API consumer         │
│ + tenacity   │    │ + domain routing     │
└──────┬───────┘    └──────────┬───────────┘
       │                       │
       └───────────┬───────────┘
                   │ raw JSON rows
                   ▼
┌─────────────────────────────────────────────────────────────┐
│                        PostgreSQL                            │
│                                                             │
│  bronze_jobs      raw JSONB, append-only, dedup per day     │
│       │                                                     │
│       ▼  dbt run                                            │
│  silver_jobs      parsed + normalised + is_it_job filter    │
│                   level inferred from title when absent     │
│                   level_source: 'field' | 'inferred_from_title' | 'unknown'
│       │                                                     │
│       ▼  dbt run                                            │
│  gold_top_skills        top IT skills by frequency          │
│  gold_jobs_by_level     Senior/Middle/Junior/Lead/Manager   │
│  gold_hiring_trend      daily job count per source          │
│  gold_company_hiring    companies ranked by open positions  │
│                                                             │
│  job_applications  user-tracked status (managed by app)     │
└────────────────────────────┬────────────────────────────────┘
                             │
                             ▼
                ┌────────────────────────┐
                │  Streamlit Dashboard   │
                │  dashboard/app.py      │
                │  localhost:8501        │
                └────────────────────────┘
```

**ITviec & VietnamWorks note:** These sources are consumed via a private API service, not scraped directly. The pipeline calls the API endpoint configured in `.env` (`JOBS_API_URL`). Jobs are routed to the correct `source` value (`itviec` or `vietnamworks`) by inspecting the `jobUrl` domain.

## Tech Stack

| Layer      | Technology                              |
|------------|-----------------------------------------|
| Scraping   | Python · requests · tenacity            |
| Storage    | PostgreSQL 17 · SQLAlchemy ORM          |
| Transform  | dbt-core · dbt-postgres                 |
| Dashboard  | Streamlit · Plotly                      |
| Infra      | Docker · Docker Compose                 |
| Testing    | pytest (scraper unit tests) · dbt tests |

## Project Structure

```
job-hunting-data-pipeline/
├── scraper/
│   ├── base.py          # Abstract scraper base class
│   ├── topdev.py        # TopDev RSC parser + scraper
│   └── itviec.py        # ITviec/VietnamWorks API consumer
├── storage/
│   ├── models.py        # SQLAlchemy ORM (bronze_jobs, job_applications)
│   ├── postgres.py      # DB connection + upsert helpers
│   └── init.sql         # Bootstrap schema (runs once on first container start)
├── transform/           # dbt project
│   ├── models/
│   │   ├── sources.yml
│   │   ├── silver/      # silver_jobs — parse, normalise, is_it_job, dedup
│   │   └── gold/        # 4 gold aggregation tables + schema tests
│   ├── macros/
│   │   └── job_classification.sql   # is_it_job() two-tier whitelist/blacklist macro
│   ├── tests/           # dbt singular tests
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── Dockerfile
├── dashboard/
│   └── app.py           # Streamlit dashboard + job application tracker
├── tests/
│   └── test_topdev_parser.py   # pytest unit tests for TopDev RSC parser
├── tools/
│   └── itviec_id_stability.py  # API ID stability checker utility
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── .gitignore
```

## Key Technical Highlights

### TopDev RSC Parsing
TopDev is built on Next.js — pages are server-rendered and embed job data as RSC (React Server Component) payloads in `self.__next_f.push(...)` calls. The scraper parses these directly with regex + JSON, with no headless browser required. Invalid JSON chunks are skipped with structured `loguru` warnings.

### is_it_job Classification
A dbt macro (`is_it_job()`) classifies each job as IT or non-IT using a two-tier keyword system applied to the job title:

- **Tier 1 (whitelist, cannot be overridden):** technical, architect, developer, engineer, devops, lập trình, kỹ sư phần mềm, an toàn thông tin, ...
- **Tier 2 (general IT keywords, blocked by blacklist):** data, tester, qa, backend, frontend, mobile, cloud, security, analyst, ...
- **Blacklist:** ngân hàng, tài chính, kế toán, tiếng hàn/nhật, sales, marketing, ...

This filters out non-IT roles (finance, HR, language jobs) that share keywords with IT titles, while preserving edge cases like `Technical Leader (Japanese N4+)` — Tier 1 `technical` wins over blacklist `japanese`.

### Level Normalisation
`silver_jobs` normalises the `level` field from raw data, with a fallback inference from job title when the field is absent (common for ITviec/VietnamWorks jobs). A `level_source` column (`field` / `inferred_from_title` / `unknown`) records confidence for downstream use.

### Data Quality
20 dbt tests across all layers: `not_null`, `unique`, `accepted_values` on key columns, plus a singular test enforcing `(scraped_date, source)` uniqueness in `gold_hiring_trend`.

27 pytest unit tests covering the TopDev RSC parser (happy path + error handling), including a recursion depth guard test for circular `$ref` chains.

## Quick Start

### Prerequisites
- Docker Desktop
- Python 3.11+

### 1. Configure environment

```bash
cp .env.example .env
# Edit .env — never commit it
```

### 2. Start PostgreSQL

```bash
docker compose up postgres -d
```

### 3. Set up Python environment

```bash
python -m venv .venv

# Windows
.venv\Scripts\activate

# macOS / Linux
source .venv/bin/activate

pip install -r requirements.txt
```

### 4. Run scrapers

```bash
# TopDev (public site)
python -m scraper.topdev

# ITviec + VietnamWorks (requires external jobs API service running)
python -m scraper.itviec
```

Both scripts are safe to re-run — they deduplicate by `(source, source_id, scraped_date)`.

### 5. Run dbt transforms

```bash
docker compose --profile dbt run --rm dbt run
```

Rebuilds `silver_jobs` and all 4 gold tables.

### 6. Run dbt tests

```bash
docker compose --profile dbt run --rm dbt test
```

### 7. Launch dashboard

```bash
streamlit run dashboard/app.py
```

Open [http://localhost:8501](http://localhost:8501).

## Bronze → Silver → Gold

| Layer  | Table(s)                                                                                              | Managed by    |
|--------|-------------------------------------------------------------------------------------------------------|---------------|
| Bronze | `bronze_jobs`                                                                                         | SQLAlchemy    |
| Silver | `silver_jobs`                                                                                         | dbt           |
| Gold   | `gold_top_skills` · `gold_jobs_by_level` · `gold_hiring_trend` · `gold_company_hiring`               | dbt           |
| App    | `job_applications`                                                                                    | SQLAlchemy    |

`job_applications` is intentionally outside dbt — it stores user-tracked application status and must never be overwritten by a `dbt run`.

## Data Sources

| Source        | Method              | Notes                                                  |
|---------------|---------------------|--------------------------------------------------------|
| TopDev        | HTTP + RSC parsing  | No headless browser; parses Next.js server payload     |
| ITviec        | External API        | Via `JOBS_API_URL` in `.env`                           |
| VietnamWorks  | External API        | Same API service; routed by `jobUrl` domain            |

## Build Phases

| Phase | Goal                               | Status |
|-------|------------------------------------|--------|
| 1     | TopDev scraper → PostgreSQL bronze | ✅     |
| 2     | Airflow daily schedule             | ⬜     |
| 3     | dbt Silver + Gold + tests          | ✅     |
| 4     | Telegram Bot notifications         | ⬜     |
| 5     | Streamlit dashboard                | ✅     |
| 6     | Docker packaging + CI/CD           | ⬜     |
