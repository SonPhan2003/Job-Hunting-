"""
TopDev scraper.

TopDev dùng Next.js App Router (React Server Components streaming).
Job data được embed trực tiếp trong HTML qua self.__next_f.push() chunks —
không cần Playwright, dùng requests + regex để parse RSC payload.

RSC format:
  self.__next_f.push([1, "<escaped_json_string>"])

Bên trong unescaped string:
  <hex_id>:<json_value>   ← ref definition
  {"id":123,"company":"$7d",...}  ← job object với $ref pointers

Approach:
  1. Fetch list page HTML
  2. Extract & unescape tất cả RSC chunks
  3. Build ref_map: {hex_id -> parsed_value}
  4. Extract job objects, resolve $refs từ ref_map
  5. Map sang schema của bronze_jobs
"""

import hashlib
import json
import re
import time
from datetime import datetime, timezone
from typing import Any

import requests
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

SOURCE = "topdev"
BASE_URL = "https://topdev.vn"
LIST_URL = f"{BASE_URL}/viec-lam-it"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
}


# ── RSC parsing ───────────────────────────────────────────────────

def _extract_rsc_text(html: str) -> tuple[str, int, int]:
    """Extract and unescape all next_f push chunks into one string.

    Returns (text, n_ok, n_fail).
    """
    chunks = re.findall(
        r'self\.__next_f\.push\(\[1,(\".*?\")\]\)',
        html,
        re.DOTALL,
    )
    parts: list[str] = []
    n_ok = n_fail = 0
    for i, c in enumerate(chunks):
        try:
            parts.append(json.loads(c))
            n_ok += 1
        except Exception as e:
            logger.warning(f"[topdev] _extract_rsc_text: chunk[{i}] json.loads failed — {e!r}")
            n_fail += 1
    return "\n".join(parts), n_ok, n_fail


def _build_ref_map(rsc: str) -> dict[str, Any]:
    """
    Parse RSC ref definitions of the form:
        <hex_id>:<json_value>\n
    Returns {hex_id: parsed_value}.
    """
    ref_map: dict[str, Any] = {}
    # Match lines like: 7d:{"id":...} or a2:"2024-01-01T..."
    for m in re.finditer(r'^([0-9a-f]+):(\{.*\}|\[.*\]|"[^"]*"|\d+|true|false|null)$',
                         rsc, re.MULTILINE):
        ref_id, raw = m.group(1), m.group(2)
        try:
            ref_map[ref_id] = json.loads(raw)
        except Exception as e:
            # Fallback: store raw string so $ref resolution can still attempt it
            logger.debug(f"[topdev] _build_ref_map: ref_id={ref_id!r} json.loads failed, storing raw — {e!r}")
            ref_map[ref_id] = raw
    return ref_map


def _resolve(value: Any, ref_map: dict[str, Any], depth: int = 0) -> Any:
    """Recursively resolve $ref pointers in a value."""
    if depth > 5:
        return value
    if isinstance(value, str) and value.startswith("$") and len(value) > 1:
        ref_id = value[1:]
        resolved = ref_map.get(ref_id, value)
        return _resolve(resolved, ref_map, depth + 1)
    if isinstance(value, dict):
        return {k: _resolve(v, ref_map, depth + 1) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve(v, ref_map, depth + 1) for v in value]
    return value


# ── Job extraction ────────────────────────────────────────────────

# RSC ref defs look like: <hex_id>:{"id":12345,"title":"..."}
# We match the opening of a job object after the ref prefix
_JOB_START = re.compile(r'(?:^[0-9a-f]+:|(?<=\n)[0-9a-f]+:)\{"id":(\d+),"title":"', re.MULTILINE)


def _extract_jobs_raw(rsc: str) -> tuple[list[dict], int, int]:
    """Extract job objects from RSC ref definitions (format: hexid:{...}).

    Returns (jobs, n_ok, n_fail).
    """
    seen_ids: set[str] = set()
    jobs: list[dict] = []
    n_ok = n_fail = 0

    for m in _JOB_START.finditer(rsc):
        job_id = m.group(1)
        if job_id in seen_ids:
            continue
        seen_ids.add(job_id)

        # Find the opening brace and walk to the matching closing brace
        brace_start = rsc.index("{", m.start())
        depth = 0
        end = brace_start
        for i, ch in enumerate(rsc[brace_start:], brace_start):
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    end = i + 1
                    break

        try:
            obj = json.loads(rsc[brace_start:end])
            if "title" in obj and "slug" in obj:
                jobs.append(obj)
                n_ok += 1
            else:
                logger.warning(
                    f"[topdev] _extract_jobs_raw: job_id={job_id} parsed OK but missing "
                    f"'title'/'slug' — keys present: {list(obj.keys())[:8]}"
                )
                n_fail += 1
        except Exception as e:
            logger.warning(
                f"[topdev] _extract_jobs_raw: job_id={job_id} brace-extract failed — {e!r}"
            )
            n_fail += 1

    return jobs, n_ok, n_fail


def _extract_company_map(rsc: str) -> dict[int, str]:
    """Build {company_id -> display_name} from RSC ref definitions."""
    company_map: dict[int, str] = {}
    for m in re.finditer(
        r'"id":(\d+),"display_name":"([^"]+)"[^}]*?"slug":"[^"]*company[^"]*"',
        rsc,
    ):
        company_map[int(m.group(1))] = m.group(2)
    return company_map


# ── HTTP ──────────────────────────────────────────────────────────

@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=2, max=10), reraise=True)
def _fetch(url: str, params: dict | None = None) -> requests.Response:
    resp = requests.get(url, headers=HEADERS, params=params, timeout=30)
    resp.raise_for_status()
    return resp


# ── Main scraper class ────────────────────────────────────────────

class TopDevScraper:
    source = SOURCE

    def __init__(self, delay: float = 2.0):
        self.delay = delay

    def _fetch_page(self, page: int) -> list[dict]:
        """Fetch one list page, return list of normalised job dicts."""
        params = {"page": page} if page > 1 else {}
        time.sleep(self.delay)
        try:
            resp = _fetch(LIST_URL, params=params)
        except Exception as e:
            logger.warning(f"[topdev] Failed to fetch page {page}: {e}")
            return []

        rsc, chunk_ok, chunk_fail = _extract_rsc_text(resp.text)
        if not rsc:
            logger.warning(f"[topdev] No RSC data on page {page}")
            return []

        ref_map = _build_ref_map(rsc)
        raw_jobs, job_extract_ok, job_extract_fail = _extract_jobs_raw(rsc)
        company_map = _extract_company_map(rsc)

        results = []
        normalise_fail = 0
        for job in raw_jobs:
            try:
                results.append(self._normalise(job, ref_map, company_map))
            except Exception as e:
                logger.warning(
                    f"[topdev] _normalise: job_id={job.get('id')} title={job.get('title')!r} "
                    f"failed — {e!r}"
                )
                normalise_fail += 1

        logger.info(
            f"[topdev] page={page} summary — "
            f"chunks: {chunk_ok} ok / {chunk_fail} fail | "
            f"job extract: {job_extract_ok} ok / {job_extract_fail} fail | "
            f"normalise: {len(results)} ok / {normalise_fail} fail"
        )
        return results

    def _normalise(self, job: dict, ref_map: dict, company_map: dict) -> dict:
        """Map raw RSC job object → bronze_jobs row."""
        job_id = str(job.get("id", ""))
        title = job.get("title", "")
        slug = job.get("slug", "")
        detail_url = job.get("detail_url") or f"{BASE_URL}/detail-jobs/{slug}"

        # Company: resolve $ref or look up by owned_id
        company_raw = _resolve(job.get("company"), ref_map)
        if isinstance(company_raw, dict):
            company_name = company_raw.get("display_name", "")
        else:
            owned_id = job.get("owned_id")
            company_name = company_map.get(owned_id, "") if owned_id else ""

        # Location: resolve addresses ref → list of {city, district, ...}
        addresses_raw = _resolve(job.get("addresses"), ref_map)
        location = ""
        if isinstance(addresses_raw, list) and addresses_raw:
            cities = []
            for addr in addresses_raw:
                if isinstance(addr, dict):
                    city = addr.get("city") or addr.get("name") or addr.get("address") or ""
                    if city:
                        cities.append(city)
                elif isinstance(addr, str) and not addr.startswith("$"):
                    cities.append(addr)
            location = ", ".join(dict.fromkeys(cities))  # unique, order-preserving

        # Salary: hidden when is_salary_visible=false → use "Thỏa thuận"
        is_salary_visible = job.get("is_salary_visible", False)
        salary_raw_obj = _resolve(job.get("salary"), ref_map)
        if not is_salary_visible:
            salary_str = "Thỏa thuận"
        elif isinstance(salary_raw_obj, dict):
            salary_str = (
                salary_raw_obj.get("display")
                or salary_raw_obj.get("salary_display")
                or ""
            )
        elif isinstance(salary_raw_obj, str) and not salary_raw_obj.startswith("$"):
            salary_str = salary_raw_obj
        else:
            salary_str = ""

        # Published date
        published_raw = _resolve(job.get("published"), ref_map)
        if isinstance(published_raw, dict):
            posted_at = published_raw.get("date") or published_raw.get("datetime")
        else:
            posted_at = str(published_raw) if published_raw else None

        skills = [s.strip() for s in job.get("skills_str", "").split(",") if s.strip()]

        raw_data = {
            "source":            SOURCE,
            "source_id":         job_id,
            "title":             title,
            "company":           company_name,
            "location":          location,
            "salary_raw":        salary_str,
            "skills":            skills,
            "job_type":          job.get("job_types_str", ""),
            "level":             job.get("job_levels_str", ""),
            "experience":        job.get("experiences_str", ""),
            "contract_type":     job.get("contract_types_str", ""),
            "status":            job.get("status_display", ""),
            "posted_at":         posted_at,
            "job_url":           detail_url,
            "slug":              slug,
        }

        return {
            "source":    SOURCE,
            "source_id": job_id,
            "job_url":   detail_url,
            "raw_data":  raw_data,
        }

    def run(self, max_pages: int = 1) -> list[dict]:
        # TopDev RSC embeds the same ~26 featured jobs regardless of page number.
        # Pagination via ?page=N returns identical data, so we fetch once.
        logger.info("[topdev] Starting scrape")
        jobs = self._fetch_page(page=1)
        logger.info(f"[topdev] Done — {len(jobs)} jobs scraped.")
        return jobs


# ── CLI entry point ───────────────────────────────────────────────

def main():
    import sys
    from storage.postgres import init_db, upsert_bronze

    init_db()
    scraper = TopDevScraper()
    jobs = scraper.run(max_pages=3)

    inserted = upsert_bronze(jobs)
    logger.info(f"Saved {inserted} new jobs to bronze_jobs.")

    if jobs:
        print("\nSample job:")
        sys.stdout.buffer.write(
            (json.dumps(jobs[0]["raw_data"], indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        )


if __name__ == "__main__":
    main()
