"""Abstract base scraper with retry + delay logic."""

import time
from abc import ABC, abstractmethod

import requests
from fake_useragent import UserAgent
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

_ua = UserAgent()


class BaseScraper(ABC):
    source: str = ""        # override in subclass, e.g. "itviec"
    base_url: str = ""

    def __init__(self, delay: float = 2.0, timeout: int = 30, max_retries: int = 3):
        self.delay = delay
        self.timeout = timeout
        self.max_retries = max_retries
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": _ua.random})

    # ── HTTP helpers ──────────────────────────────────────────────

    def _get(self, url: str, **kwargs) -> requests.Response:
        """GET with retry + polite delay."""
        @retry(
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=1, min=2, max=10),
            reraise=True,
        )
        def _fetch():
            resp = self.session.get(url, timeout=self.timeout, **kwargs)
            resp.raise_for_status()
            # Force UTF-8: many endpoints omit charset in Content-Type,
            # causing requests to default to ISO-8859-1 and corrupt Vietnamese text.
            resp.encoding = "utf-8"
            return resp

        time.sleep(self.delay)
        return _fetch()

    # ── Interface ─────────────────────────────────────────────────

    @abstractmethod
    def get_job_urls(self, max_pages: int = 5) -> list[str]:
        """Return a list of individual job detail URLs to scrape."""

    @abstractmethod
    def parse_job(self, url: str) -> dict | None:
        """
        Scrape a single job page and return a dict suitable for bronze_jobs.raw_data.
        Return None if the page is unavailable / not a valid job.
        Expected keys: title, company, location, salary_raw, skills, job_type,
                       level, posted_at (ISO string or None), job_url, source, source_id.
        """

    def run(self, max_pages: int = 5) -> list[dict]:
        """
        Full scrape: discover URLs → parse each → return list of raw dicts.
        Caller is responsible for persisting to bronze_jobs.
        """
        logger.info(f"[{self.source}] Starting scrape (max_pages={max_pages})")
        urls = self.get_job_urls(max_pages=max_pages)
        logger.info(f"[{self.source}] Found {len(urls)} job URLs")

        results = []
        for i, url in enumerate(urls, 1):
            try:
                job = self.parse_job(url)
                if job:
                    results.append(job)
            except Exception as e:
                logger.warning(f"[{self.source}] Failed to parse {url}: {e}")

            if i % 10 == 0:
                logger.info(f"[{self.source}] Progress: {i}/{len(urls)}")

        logger.info(f"[{self.source}] Done — {len(results)} jobs scraped.")
        return results
