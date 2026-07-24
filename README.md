# Job Hunting Data Pipeline

A Data Engineering portfolio project — and a real job search tool — that scrapes Vietnamese IT job sites daily, transforms raw data with dbt, and delivers matching jobs to Telegram. Runs fully automated on Airflow.

**Current data:** 640+ jobs · 150+ companies · 250+ IT roles · sources: TopDev, ITviec, VietnamWorks

Scrapes the first 30 pages per run (~450 most recent listings), 3x daily.
Data covers 10 collection days between 2026-07-03 and present — not a continuous daily series.

## Architecture

```mermaid
flowchart LR
    subgraph sources[" "]
        TD[TopDev<br/>Next.js RSC]
        API[ITviec / VietnamWorks<br/>external API service]
    end

    subgraph airflow["Airflow DAG · 0 8,14,20 UTC"]
        direction LR
        ST[scrape_topdev] --> DD[dbt_deps]
        SI[scrape_itviec] --> DD
        DD --> DR[dbt_run] --> DT[dbt_test] --> TN[telegram_notify]
    end

    subgraph pg["PostgreSQL"]
        direction TB
        B[(bronze_jobs<br/>landing zone, JSONB)]
        S[(silver_jobs<br/>parsed · is_it_job · level)]
        G[(4 gold tables)]
        APP[(job_applications<br/>notification_log)]
        B -->|dbt| S -->|dbt| G
    end

    TD --> ST
    API --> SI
    ST --> B
    SI --> B
    TN --> TG[Telegram digest]
    G --> SL[Streamlit dashboard]
    S --> SL
    APP --- SL

    style airflow fill:none
    style pg fill:none
    style sources fill:none
```

![Airflow DAG — 6/6 tasks green](docs/images/airflow-dag.png)


**ITviec & VietnamWorks:** consumed via a private API service, not scraped directly. `scrape_itviec` exits non-zero if the API is unreachable — fail fast, no silent green in Airflow.

## Tech Stack

| Layer         | Technology                                      |
|---------------|-------------------------------------------------|
| Scraping      | Python · requests · tenacity                    |
| Storage       | PostgreSQL 17 · SQLAlchemy ORM                  |
| Transform     | dbt-core 1.8 · dbt-postgres · dbt-utils 1.2.0  |
| Orchestration | Apache Airflow 2.9.1 (LocalExecutor)            |
| Notification  | Telegram Bot API                                |
| Dashboard     | Streamlit · Plotly                              |
| Infra         | Docker · Docker Compose                         |
| Testing       | pytest · dbt data tests                         |

## Quick Start

### Prerequisites
- Docker Desktop
- Python 3.11+
- *(Optional)* External jobs API service for ITviec/VietnamWorks data. Without it, `scrape_itviec` will intentionally fail — TopDev runs independently.

### Option A — Full stack with Airflow (recommended)

```bash
cp .env.example .env
# Fill in: POSTGRES_PASSWORD, AIRFLOW_FERNET_KEY, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID

docker compose up -d
```

Open [http://localhost:8080](http://localhost:8080), enable the `job_hunting_pipeline` DAG, and trigger a run. The DAG scrapes, transforms, tests, and notifies in sequence — 6 tasks visible in the Graph view.

### Option B — Manual, step by step

```bash
# 1. Start PostgreSQL
docker compose up postgres -d

# 2. Python environment
python -m venv .venv
.venv\Scripts\activate      # Windows
pip install -r requirements.txt

# 3. Scrape
python -m scraper.topdev    # public, no API dependency

# 4. Transform (requires dbt + postgres adapter)
cd transform
dbt deps --profiles-dir .
dbt build --profiles-dir . --target-path /tmp/dbt_target

# 5. Dashboard
streamlit run dashboard/app.py
```

## Screenshots

### Streamlit Dashboard
![Charts](docs/images/streamlit-dashboard-charts.png)
*Sidebar filters + 4 Gold-backed charts. Top skills reflect real market composition — banking domain skills rank high because a single bank posts 51 of the 257 IT roles.*

![Detail table](docs/images/streamlit-dashboard-table.png)
*Detail table with per-row application status tracking.*

### Telegram Digest
![Telegram job alert](docs/images/telegram-digest.png)
*The bot always sends — even when there are no matches — so a silent pipeline is distinguishable from a healthy one with nothing to report.*

## Project Structure

```
Job-Hunting/
├── scraper/
│   ├── base.py                   # BaseScraper — legacy abstract class, currently unused
│   ├── topdev.py                 # Next.js RSC parser (2 formats)
│   └── itviec.py                 # ITviec/VietnamWorks API consumer
├── storage/
│   ├── models.py                 # SQLAlchemy ORM (bronze_jobs, job_applications)
│   ├── postgres.py               # DB connection + upsert helpers
│   ├── init.sql                  # Bootstrap schema + ALTER ROLE client_encoding
│   └── init_airflow_db.sql       # Creates airflow_meta database
├── transform/                    # dbt project
│   ├── models/
│   │   ├── sources.yml
│   │   ├── silver/               # silver_jobs: parse, normalise, is_it_job, dedup
│   │   └── gold/                 # 4 gold aggregation tables + schema tests
│   ├── macros/
│   │   └── job_classification.sql   # is_it_job() two-tier whitelist/blacklist
│   ├── packages.yml              # dbt-utils 1.2.0
│   ├── dbt_project.yml
│   └── profiles.yml
├── dags/
│   └── job_hunting_pipeline.py   # Airflow DAG: 6 tasks, 0 8,14,20 UTC
├── notifier/
│   ├── telegram_bot.py           # Query silver_jobs → send Telegram digest
│   └── config.py                 # MATCH_KEYWORDS (EN+VI) · MATCH_LEVEL
├── dashboard/
│   └── app.py                    # Streamlit dashboard + job application tracker
├── tests/
│   ├── test_topdev_parser.py     # 27 pytest tests: RSC parser + $ref resolution
│   ├── test_topdev_rsc.py        # 12 pytest tests: RSC format detection
│   └── test_scraper_encoding.py  # 3 pytest tests: UTF-8 fix + mutation test
├── tools/
│   └── itviec_id_stability.py
├── docs/
│   └── images/                   # Screenshots for README
├── Dockerfile.airflow            # Airflow image with isolated /opt/venv-pipeline
├── docker-compose.yml
├── requirements.txt
├── requirements-airflow.txt
├── PROGRESS.md                   # Architecture decisions + known technical debts
├── .env.example
└── .gitignore
```

## Bronze → Silver → Gold

| Layer  | Table(s)                                                                                        | Managed by  |
|--------|-------------------------------------------------------------------------------------------------|-------------|
| Bronze | `bronze_jobs`                                                                                   | SQLAlchemy  |
| Silver | `silver_jobs`                                                                                   | dbt         |
| Gold   | `gold_top_skills` · `gold_jobs_by_level` · `gold_hiring_trend` · `gold_company_hiring`         | dbt         |
| App    | `job_applications` · `notification_log`                                                         | SQLAlchemy  |

`job_applications` is intentionally outside dbt — it stores user-tracked application status and must never be overwritten by `dbt run`. `notification_log` deduplicates Telegram alerts across DAG retries.

`gold_jobs_by_level` buckets: Senior · Middle · Junior · Fresher · Intern · Lead · Manager · All Levels · Unknown.

## Key Technical Highlights

### TopDev RSC Parsing
TopDev is built on Next.js — pages embed job data as RSC (React Server Component) payloads. The scraper parses these directly with regex + JSON, no headless browser required. The `/jobs/search` endpoint returns `Content-Type: text/x-component` with no charset declaration; RFC 2616 causes `requests` to default to ISO-8859-1, corrupting Vietnamese diacritics. `topdev._fetch()` sets `resp.encoding = "utf-8"` before `resp.text` is read. Verified by mutation test: commenting the line causes `test_topdev_fetch_forces_utf8` and `test_no_mojibake_in_vietnamese_titles` to fail.

### is_it_job Classification
A dbt macro classifies jobs as IT or non-IT via a two-tier keyword system applied to the title:

- **Tier 1 (whitelist, cannot be overridden):** technical, architect, developer, engineer, devops, lập trình, kỹ sư phần mềm, ...
- **Tier 2 (general IT, blocked by blacklist):** data, tester, qa, backend, frontend, cloud, analyst, ...
- **Blacklist:** ngân hàng, tài chính, kế toán, sales, marketing, ...

Preserves edge cases: `Technical Leader (Japanese N4+)` — Tier 1 `technical` wins over the Japanese blacklist entry.

### Level Normalisation
`silver_jobs` normalises the `level` field from raw data, with fallback inference from job title when absent. A `level_source` column (`field` / `inferred_from_title` / `unknown`) records confidence for downstream consumers.

### Data Quality
20 dbt data tests across all layers: `not_null`, `unique`, `accepted_values` on key columns, `dbt_utils.unique_combination_of_columns` on `gold_company_hiring (company, source)`.

42 pytest unit tests: 27 covering the TopDev RSC parser, 12 covering RSC format detection (both legacy `__next_f` and raw stream), 3 covering encoding correctness. Mutation-verified.

## Design Decisions

- **dbt owns Silver/Gold; SQLAlchemy owns Bronze and app tables.** dbt models are idempotent and safe to re-run. Tables with user state (`job_applications`, `notification_log`) are managed by the ORM and never touched by `dbt run`.

- **Isolated `/opt/venv-pipeline` inside Airflow.** Airflow 2.9.1 pins SQLAlchemy < 2.0 via its constraint file, but `storage/models.py` uses `DeclarativeBase` (SA 2.0 API). A separate venv in the Airflow image installs the full project requirements without Airflow's version constraints.

- **Fail fast: scrapers exit non-zero on 0 rows or unreachable API.** `scrape_itviec` re-raises the connection exception instead of returning `[]`. Both scrapers call `sys.exit(1)` when 0 jobs are ingested. Airflow retries; silent green is not an option.

- **Encoding fixed at source, not patched downstream.** A previous `fix_enc()` dbt macro tried to heal mojibake in Silver — it guarded on `LIKE '%Ã%'` which is wrong (Ã is valid Vietnamese: NHÃN, MÃ, XÃ) and missed lowercase cases. The fix belongs in the scraper's fetch function — `topdev._fetch()` sets `resp.encoding` before `resp.text` is ever read.

## Data Sources

| Source       | Method             | Notes                                                    |
|--------------|--------------------|----------------------------------------------------------|
| TopDev       | HTTP + RSC parsing | No headless browser; parses Next.js server-side payload  |
| ITviec       | External API       | Via `JOBS_API_URL`; fails fast if service is down        |
| VietnamWorks | External API       | Same service; routed by `jobUrl` domain                  |

## Roadmap

- [ ] Fix `scraped_date` → `first_seen_at` in bot query so only genuinely new jobs trigger alerts (PROGRESS.md #7, #8, #13)
- [ ] GitHub Actions CI: `pytest` + `dbt build` on every PR
- [ ] `dbt docs generate` + serve for lineage graph
