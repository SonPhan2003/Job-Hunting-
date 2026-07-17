"""
TopDev scraper.

TopDev dùng Next.js App Router (React Server Components streaming).
Job data được embed trực tiếp trong RSC stream — không cần Playwright,
dùng requests + regex/json để parse RSC payload.

Two RSC formats observed over time:

  legacy (pre-2026-07-16):
    Response body contains self.__next_f.push([1, "<escaped_json_string>"]) chunks.
    Each chunk is a JSON-escaped RSC text with hex_id:value ref definitions.
    Job objects appear as individual ref entries:
      1a:{"id":123,"title":"...", "slug":"..."}

  raw stream (≥ 2026-07-16):
    Response body IS the RSC stream directly (hex_id:value lines).
    Job objects are embedded as a prop in the React element tree:
      ["$","$L1f", null, {"jobs": [{"id":123,"title":"..."}, ...]}]

Approach:
  1. Fetch /jobs/search with RSC headers
  2. Detect format in _extract_rsc_text → return RSC text
  3. Build ref_map: {hex_id -> parsed_value} (used for $ref resolution)
  4. Extract job objects via _extract_jobs_raw (handles both formats)
  5. Resolve $refs, map → bronze_jobs schema via _normalise
"""

import json
import random
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

SOURCE = "topdev"
BASE_URL = "https://topdev.vn"
LIST_URL = f"{BASE_URL}/jobs/search"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "en-US,en;q=0.9",
    # Required for Next.js RSC endpoint — returns raw RSC stream with paginated job data
    "Accept": "text/x-component",
    "RSC": "1",
    "Next-Url": "/viec-lam-it",
    "Next-Router-State-Tree": (
        "%5B%22%22%2C%7B%22children%22%3A%5B%22(viec-lam)%22%2C%7B%22children%22%3A"
        "%5B%22viec-lam-it%22%2C%7B%22children%22%3A%5B%22__PAGE__%22%2C%7B%7D%5D%7D%5D%7D%5D%7D%5D"
    ),
}


# ── RSC parsing ───────────────────────────────────────────────────

# Matches the start of a raw RSC stream line: hex_id followed by a value token.
_RSC_RAW_STREAM_RE = re.compile(r'^[0-9a-f]+:[{\["TI]', re.MULTILINE)


def _extract_rsc_text(html: str) -> tuple[str, int, int]:
    """Detect RSC format and return RSC text for downstream parsing.

    Two formats supported:
      legacy:     body has self.__next_f.push([1,"..."]) chunks — extract + unescape
      raw stream: body IS the RSC stream (hex_id:value lines) — return as-is

    Returns (rsc_text, n_ok, n_fail).
    Raises RuntimeError if neither format matches — never returns empty string silently.
    """
    if "__next_f" in html:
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
        logger.info(f"[topdev] RSC format: legacy ({n_ok} chunks, {n_fail} failed)")
        return "\n".join(parts), n_ok, n_fail

    if _RSC_RAW_STREAM_RE.search(html):
        logger.info("[topdev] RSC format: raw stream")
        return html, 0, 0

    raise RuntimeError(
        f"[topdev] _extract_rsc_text: unrecognised RSC format "
        f"(len={len(html)}, first 120 chars={html[:120]!r})"
    )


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

# Legacy format: individual RSC ref entries like hex_id:{"id":N,"title":"..."}
_JOB_START = re.compile(r'(?:^[0-9a-f]+:|(?<=\n)[0-9a-f]+:)\{"id":(\d+),"title":"', re.MULTILINE)

# Raw stream format: jobs embedded as a React prop {"jobs":[...]}
_JOBS_ARRAY_RE = re.compile(r'"jobs":\[')
_JSON_DECODER = json.JSONDecoder()


def _extract_jobs_raw(rsc: str) -> tuple[list[dict], int, int]:
    """Extract job objects from RSC text. Handles both RSC formats.

    legacy:     individual hex_id:{"id":N,"title":"..."} ref entries
    raw stream: jobs embedded as {"jobs":[...]} prop in React element tree

    Returns (jobs, n_ok, n_fail).
    Raises RuntimeError when raw stream format is detected but no valid jobs array found.
    """
    seen_ids: set[str] = set()
    jobs: list[dict] = []
    n_ok = n_fail = 0

    # ── Legacy branch ─────────────────────────────────────────────
    legacy_matches = list(_JOB_START.finditer(rsc))
    if legacy_matches:
        for m in legacy_matches:
            job_id = m.group(1)
            if job_id in seen_ids:
                continue
            seen_ids.add(job_id)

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


    # ── Raw stream branch ─────────────────────────────────────────
    # Jobs are a prop of a React element: ["$","$Lxx",null,{"jobs":[...]}]
    # Log every occurrence for diagnosability — byte order is the only reliable
    # discriminator between the main list and sidebar/featured lists.
    occurrences = list(_JOBS_ARRAY_RE.finditer(rsc))
    log_parts: list[str] = []
    chosen: list[dict] | None = None

    for idx, m in enumerate(occurrences):
        try:
            arr, _ = _JSON_DECODER.raw_decode(rsc, m.end() - 1)  # m.end()-1 points to '['
        except Exception as e:
            log_parts.append(f"[{idx}] pos={m.start()} parse_error={e!r}")
            continue

        has_title = bool(arr) and isinstance(arr[0].get("title"), str)
        chosen_tag = " ← CHOSEN" if chosen is None and has_title else ""
        log_parts.append(
            f"[{idx}] pos={m.start()} items={len(arr)} has_title={has_title}{chosen_tag}"
        )
        if chosen is None and has_title:
            chosen = arr

    logger.info(
        f"[topdev] jobs arrays found: {len(occurrences)} → "
        + (", ".join(log_parts) if log_parts else "(none)")
    )

    if chosen is None:
        raise RuntimeError(
            f"[topdev] _extract_jobs_raw (raw stream): no valid 'jobs' array — "
            f"{len(occurrences)} occurrence(s), none with arr[0]['title'] as string"
        )

    for job in chosen:
        job_id = str(job.get("id", ""))
        if job_id in seen_ids:
            continue
        seen_ids.add(job_id)
        if "title" in job and "slug" in job:
            jobs.append(job)
            n_ok += 1
        else:
            logger.warning(
                f"[topdev] _extract_jobs_raw (raw stream): job_id={job_id} missing "
                f"'title'/'slug' — keys: {list(job.keys())[:8]}"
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
    # Force UTF-8: text/x-component has no charset declaration so requests
    # defaults to ISO-8859-1, causing Vietnamese diacritics to double-encode.
    resp.encoding = "utf-8"
    return resp


# ── Main scraper class ────────────────────────────────────────────

_CHECKPOINT_FILE = Path(__file__).parent / ".topdev_checkpoint"
_DELAY_MIN = 2.0
_DELAY_MAX = 5.0


class _BotBlocked(Exception):
    """Raised when a response suggests we are being rate-limited or blocked."""


class TopDevScraper:
    source = SOURCE

    def _fetch_page(self, page: int) -> list[dict]:
        """Fetch one list page, return list of normalised job dicts."""
        delay = random.uniform(_DELAY_MIN, _DELAY_MAX)
        logger.debug(f"[topdev] Sleeping {delay:.1f}s before page {page}")
        time.sleep(delay)

        try:
            resp = _fetch(LIST_URL, params={"page": page})
        except Exception as e:
            logger.warning(f"[topdev] Failed to fetch page {page}: {e}")
            return []

        # Bot-block detection: unexpected status or non-RSC content
        if resp.status_code in (429, 403):
            raise _BotBlocked(
                f"Nghi ngo bi chan o trang {page}: HTTP {resp.status_code}"
            )
        ct = resp.headers.get("content-type", "")
        if "text/x-component" not in ct:
            raise _BotBlocked(
                f"Nghi ngo bi chan o trang {page}: content-type={ct!r} (expected text/x-component)"
            )

        try:
            rsc, _, _ = _extract_rsc_text(resp.text)
        except RuntimeError as e:
            raise _BotBlocked(str(e))
        if not rsc.strip():
            logger.warning(f"[topdev] Empty RSC response on page {page}")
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

        # Location: resolve addresses ref → extract city string
        addresses_raw = _resolve(job.get("addresses"), ref_map)
        location = ""
        if isinstance(addresses_raw, list) and addresses_raw:
            # Legacy format: list of address dicts with city/name/address keys
            cities = []
            for addr in addresses_raw:
                if isinstance(addr, dict):
                    city = addr.get("city") or addr.get("name") or addr.get("address") or ""
                    if city:
                        cities.append(city)
                elif isinstance(addr, str) and not addr.startswith("$"):
                    cities.append(addr)
            location = ", ".join(dict.fromkeys(cities))  # unique, order-preserving
        elif isinstance(addresses_raw, dict):
            # Raw stream format: {"address_region_list": "Hà Nội, ...", ...}
            location = addresses_raw.get("address_region_list", "")
            if not location:
                logger.warning(
                    f"[topdev] _normalise: job_id={job_id} addresses dict has no "
                    f"'address_region_list' — keys: {list(addresses_raw.keys())[:8]}"
                )
        elif addresses_raw is not None:
            logger.warning(
                f"[topdev] _normalise: job_id={job_id} addresses unrecognised shape "
                f"{type(addresses_raw).__name__!r} — location will be empty"
            )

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

    @staticmethod
    def _load_checkpoint() -> int:
        """Return the last successfully crawled page (0 if none)."""
        try:
            return int(_CHECKPOINT_FILE.read_text().strip())
        except Exception:
            return 0

    @staticmethod
    def _save_checkpoint(page: int) -> None:
        _CHECKPOINT_FILE.write_text(str(page))

    @staticmethod
    def clear_checkpoint() -> None:
        _CHECKPOINT_FILE.unlink(missing_ok=True)

    def run(self, max_pages: int = 30, resume: bool = False) -> list[dict]:
        start_page = 1
        if resume:
            last = self._load_checkpoint()
            if last > 0:
                start_page = last + 1
                logger.info(f"[topdev] Resuming from page {start_page} (checkpoint: page {last})")

        logger.info(f"[topdev] Starting scrape pages {start_page}–{max_pages}")
        all_jobs: list[dict] = []
        seen_ids: set[str] = set()

        for page in range(start_page, max_pages + 1):
            try:
                page_jobs = self._fetch_page(page=page)
            except _BotBlocked as e:
                logger.error(f"[topdev] {e} — dung crawl ngay lap tuc")
                break

            new_jobs = [j for j in page_jobs if j["source_id"] not in seen_ids]
            for j in new_jobs:
                seen_ids.add(j["source_id"])
            all_jobs.extend(new_jobs)
            logger.info(
                f"[topdev] page={page} — {len(new_jobs)} new jobs "
                f"(skipped {len(page_jobs) - len(new_jobs)} dupes) | total so far: {len(all_jobs)}"
            )

            if not new_jobs:
                logger.info(f"[topdev] No new jobs on page {page} — stopping early")
                self.clear_checkpoint()
                break

            self._save_checkpoint(page)

        logger.info(f"[topdev] Done — {len(all_jobs)} jobs scraped.")
        return all_jobs


# ── CLI entry point ───────────────────────────────────────────────

def main():
    import sys
    from storage.postgres import init_db, upsert_bronze

    init_db()
    scraper = TopDevScraper()
    jobs = scraper.run()

    inserted = upsert_bronze(jobs)
    logger.info(f"Saved {inserted} new jobs to bronze_jobs.")

    if not jobs:
        logger.error("[topdev] 0 jobs ingested — scraper returned empty (bot-blocked or no pages?)")
        sys.exit(1)

    if jobs:
        print("\nSample job:")
        sys.stdout.buffer.write(
            (json.dumps(jobs[0]["raw_data"], indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        )


if __name__ == "__main__":
    main()
