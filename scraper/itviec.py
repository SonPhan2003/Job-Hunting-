"""
ITviec scraper — consumes data via internal API service (built by external team).

API endpoint: GET http://localhost:5000/api/Job/GetJob
Returns a JSON array of job objects. No authentication required (local service).

Field mapping:
  id            → source_id
  jobName       → title
  companyName   → company
  location      → location
  salary        → salary_raw  (0.00 = undisclosed → "Thoa thuan")
  skills        → skills[]
  publishedDate → posted_at   (ISO 8601, compatible with silver_jobs parser)
  jobUrl        → job_url
"""

import html
import os
import re
from typing import Any
from urllib.parse import urlparse

import requests
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

SOURCE = "itviec"  # fallback; per-job source is derived from jobUrl domain
_DEFAULT_API_URL = "http://localhost:5000/api/Job/GetJob"

_DOMAIN_TO_SOURCE = {
    "itviec.com": "itviec",
    "www.itviec.com": "itviec",
    "vietnamworks.com": "vietnamworks",
    "www.vietnamworks.com": "vietnamworks",
}


def _source_from_url(url: str) -> str:
    netloc = urlparse(url).netloc.lower()
    return _DOMAIN_TO_SOURCE.get(netloc, SOURCE)


def _api_url() -> str:
    return os.getenv("JOBS_API_URL", _DEFAULT_API_URL)


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=2, max=10), reraise=True)
def _fetch_jobs() -> list[dict[str, Any]]:
    url = _api_url()
    resp = requests.get(url, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    # API returns either a plain list or {"value": [...]}
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and "value" in data:
        return data["value"]
    raise ValueError(
        f"Unexpected API response shape: {type(data)}, "
        f"keys={list(data.keys()) if isinstance(data, dict) else 'n/a'}"
    )


def _source_id(job: dict[str, Any], job_url: str) -> str:
    """Use jobKey when available; fall back to trailing number in URL slug."""
    key = str(job.get("jobKey", "")).strip()
    if key:
        return key
    path = job_url.split("?")[0].rstrip("/")
    m = re.search(r"-(\d+)$", path)
    if m:
        return m.group(1)
    return str(job["id"])  # last resort: internal DB PK


def _normalise(job: dict[str, Any]) -> dict:
    job_url = html.unescape(job.get("jobUrl", ""))
    job_id  = _source_id(job, job_url)
    source  = _source_from_url(job_url)

    salary_val = job.get("salary", 0)
    salary_str = "Thoa thuan" if not salary_val or salary_val == 0 else str(salary_val)

    raw_data = {
        "source":        source,
        "source_id":     job_id,
        "title":         job.get("jobName", ""),
        "company":       job.get("companyName", ""),
        "location":      job.get("location", ""),
        "salary_raw":    salary_str,
        "skills":        job.get("skills") or [],
        "job_type":      "",
        "level":         "",
        "experience":    "",
        "contract_type": "",
        "posted_at":     job.get("publishedDate", ""),
        "job_url":       job_url,
        "slug":          job.get("jobKey", ""),
    }

    return {
        "source":    source,
        "source_id": job_id,
        "job_url":   job_url,
        "raw_data":  raw_data,
    }


class ITviecScraper:
    source = SOURCE

    def run(self) -> list[dict]:
        logger.info(f"[itviec] Fetching from {_api_url()}")
        try:
            raw_jobs = _fetch_jobs()
        except Exception as e:
            logger.error(f"[itviec] API fetch failed after retries: {e}")
            raise

        logger.info(f"[itviec] {len(raw_jobs)} jobs received from API")

        results, fail = [], 0
        for job in raw_jobs:
            try:
                results.append(_normalise(job))
            except Exception as e:
                logger.warning(
                    f"[itviec] _normalise: id={job.get('id')} "
                    f"name={job.get('jobName')!r} failed — {e!r}"
                )
                fail += 1

        logger.info(f"[itviec] Done — {len(results)} normalised / {fail} failed")
        return results


def main():
    import sys
    import json
    from storage.postgres import init_db, upsert_bronze

    init_db()
    jobs = ITviecScraper().run()
    inserted = upsert_bronze(jobs)
    logger.info(f"[itviec] Saved {inserted}/{len(jobs)} new jobs to bronze_jobs.")

    if not jobs:
        logger.error("[itviec] 0 jobs ingested — check API connectivity")
        sys.exit(1)

    if jobs:
        print("\nSample job:")
        sys.stdout.buffer.write(
            (json.dumps(jobs[0]["raw_data"], indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        )


if __name__ == "__main__":
    main()
