"""
Telegram Bot Notifier — sends a daily digest of new IT jobs.

Logic:
  1. Query silver_jobs scraped today (is_it_job = true)
  2. Filter by MATCH_KEYWORDS / MATCH_LEVEL from notifier/config.py
  3. Exclude jobs already in job_applications (status IS NOT NULL)
  4. Exclude jobs already logged in notification_log
  5. Send one digest message (or "no new jobs" if empty)
  6. Insert sent jobs into notification_log

Run: python -m notifier.telegram_bot
"""

import os
import sys

import requests
from dotenv import load_dotenv
from loguru import logger
from sqlalchemy import text

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

from storage.postgres import get_engine, init_db  # noqa: E402
from notifier.config import MATCH_KEYWORDS, MATCH_LEVEL  # noqa: E402

_TOKEN   = os.getenv("TELEGRAM_BOT_TOKEN", "")
_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
_TG_URL  = f"https://api.telegram.org/bot{_TOKEN}/sendMessage"


# ── DB bootstrap ──────────────────────────────────────────────────────────────

def _ensure_notification_log(conn) -> None:
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS notification_log (
            source      TEXT NOT NULL,
            source_id   TEXT NOT NULL,
            notified_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (source, source_id)
        )
    """))
    conn.commit()


# ── Job query ─────────────────────────────────────────────────────────────────

def _fetch_new_jobs(conn) -> list[dict]:
    rows = conn.execute(text("""
        SELECT s.source, s.source_id, s.title, s.company,
               s.salary_raw, s.job_url, s.level
        FROM silver_jobs s
        WHERE s.is_it_job = true
          AND s.scraped_date = current_date
          AND NOT EXISTS (
              SELECT 1 FROM job_applications ja
              WHERE ja.source = s.source
                AND ja.source_id = s.source_id
                AND ja.status IS NOT NULL
          )
          AND NOT EXISTS (
              SELECT 1 FROM notification_log nl
              WHERE nl.source = s.source
                AND nl.source_id = s.source_id
          )
        ORDER BY s.title
    """)).fetchall()

    jobs = [dict(r._mapping) for r in rows]

    # Filter by MATCH_KEYWORDS (any keyword in title)
    if MATCH_KEYWORDS:
        kw_lower = [k.lower() for k in MATCH_KEYWORDS]
        jobs = [
            j for j in jobs
            if any(kw in (j["title"] or "").lower() for kw in kw_lower)
        ]

    # Filter by MATCH_LEVEL
    if MATCH_LEVEL:
        lvl_set = {l.lower() for l in MATCH_LEVEL}
        jobs = [j for j in jobs if (j["level"] or "").lower() in lvl_set]

    return jobs


# ── Message builder ───────────────────────────────────────────────────────────

def _build_message(jobs: list[dict]) -> str:
    if not jobs:
        return "Hom nay khong co job moi phu hop voi bo loc cua ban."

    lines = [f"{len(jobs)} job moi hom nay:\n"]
    for j in jobs:
        salary = f"  Luong: {j['salary_raw']}\n" if j.get("salary_raw") else ""
        level  = f"  Level: {j['level']}\n" if j.get("level") else ""
        lines.append(
            f">> {j['title']}\n"
            f"  Cong ty: {j['company']}\n"
            f"{level}"
            f"{salary}"
            f"  {j['job_url']}\n"
        )
    return "\n".join(lines)


# ── Telegram send ─────────────────────────────────────────────────────────────

_MAX_MSG_LEN = 4000  # Telegram limit is 4096; leave headroom


def _send_one(text_body: str) -> bool:
    resp = requests.post(
        _TG_URL,
        data={"chat_id": _CHAT_ID, "text": text_body},
        timeout=15,
    )
    if resp.ok:
        return True
    logger.error(f"[telegram] Send failed: {resp.status_code} {resp.text}")
    return False


def _send(message: str) -> bool:
    if not _TOKEN or not _CHAT_ID:
        logger.error("[telegram] TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not set in .env")
        return False

    # Split into chunks that fit within Telegram's message length limit
    chunks, current = [], ""
    for line in message.split("\n"):
        if len(current) + len(line) + 1 > _MAX_MSG_LEN:
            chunks.append(current)
            current = line
        else:
            current = (current + "\n" + line) if current else line
    if current:
        chunks.append(current)

    ok = all(_send_one(chunk) for chunk in chunks)
    if ok:
        logger.info(f"[telegram] Sent {len(chunks)} message(s) successfully")
    return ok


# ── Log sent jobs ─────────────────────────────────────────────────────────────

def _log_sent(conn, jobs: list[dict]) -> None:
    for j in jobs:
        conn.execute(text("""
            INSERT INTO notification_log (source, source_id, notified_at)
            VALUES (:source, :source_id, NOW())
            ON CONFLICT (source, source_id) DO NOTHING
        """), {"source": j["source"], "source_id": j["source_id"]})
    conn.commit()


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    init_db()
    engine = get_engine()

    with engine.begin() as conn:
        _ensure_notification_log(conn)

    with engine.connect() as conn:
        jobs = _fetch_new_jobs(conn)
        logger.info(f"[telegram] {len(jobs)} new matching jobs found")

        message = _build_message(jobs)
        sent = _send(message)

        if sent and jobs:
            with engine.begin() as wconn:
                _log_sent(wconn, jobs)
                logger.info(f"[telegram] Logged {len(jobs)} jobs to notification_log")


if __name__ == "__main__":
    main()
