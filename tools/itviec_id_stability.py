"""
ITviec ID Stability Checker

Usage:
    python tools/itviec_id_stability.py              # Run once → save snapshot
    python tools/itviec_id_stability.py --compare    # Compare 2 latest snapshots
"""

import argparse
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path

# Force UTF-8 output on Windows terminals
if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import requests

API_URL = os.getenv("JOBS_API_URL", "http://localhost:5000/api/Job/GetJob")
SNAPSHOT_DIR = Path(__file__).parent / "snapshots"

_ID_FROM_URL_RE = re.compile(r"[?&](\d+)(?:[&?]|$)|/(\d+)\??$|(\d+)$")


def _extract_id_from_url(url: str) -> str | None:
    """Extract numeric ID from the end of jobUrl (before '?')."""
    if not url:
        return None
    # Strip query string, grab last numeric segment
    path = url.split("?")[0].rstrip("/")
    parts = path.split("/")
    for part in reversed(parts):
        if part.isdigit():
            return part
    # Fallback: grab digits before '?' in query string
    m = re.search(r"[?&](\d+)(?:[&?]|$)", url)
    return m.group(1) if m else None


def fetch_jobs() -> list[dict]:
    resp = requests.get(API_URL, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and "value" in data:
        return data["value"]
    raise ValueError(f"Unexpected response shape: {type(data)}")


def save_snapshot(jobs: list[dict]) -> Path:
    SNAPSHOT_DIR.mkdir(exist_ok=True)
    ts = datetime.now().strftime("%Y-%m-%d_%Hh%M")
    path = SNAPSHOT_DIR / f"snapshot_{ts}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(jobs, f, ensure_ascii=False, indent=2)
    return path


def load_snapshot(path: Path) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _report_dupes(jobs: list[dict], field: str, label: str):
    """Count duplicates for a given field using Counter; print details."""
    from collections import Counter

    values = [str(j.get(field, "")) for j in jobs]
    counter = Counter(values)
    dupes = {k: v for k, v in counter.items() if v > 1}

    if not dupes:
        print(f"  OK  {field}: all {len(counter)} values unique")
        return

    empty_count = dupes.pop("", 0)
    print(f"  !! {field}: {len(dupes)} duplicate values"
          + (f" + {empty_count} empty/missing" if empty_count else ""))

    # Print up to 5 duplicate groups with job details
    for val, count in sorted(dupes.items(), key=lambda x: -x[1])[:5]:
        rows = [j for j in jobs if str(j.get(field, "")) == val]
        print(f"     {field}={val!r} appears {count}x:")
        for r in rows[:3]:
            print(f"       jobName={r.get('jobName','')!r}  "
                  f"company={r.get('companyName','')!r}  "
                  f"id={r.get('id')}  jobKey={r.get('jobKey','')!r}")
        if len(rows) > 3:
            print(f"       ... and {len(rows)-3} more")

    if empty_count:
        empty_rows = [j for j in jobs if not j.get(field)]
        print(f"     (empty {field}) — {empty_count} jobs, e.g.:")
        for r in empty_rows[:3]:
            print(f"       id={r.get('id')}  jobName={r.get('jobName','')!r}  "
                  f"jobKey={r.get('jobKey','')!r}")


def analyse_snapshot(jobs: list[dict], label: str):
    """Check uniqueness of id and jobKey within a single snapshot."""
    print(f"\n[{label}] {len(jobs)} jobs total")

    _report_dupes(jobs, "id", label)
    _report_dupes(jobs, "jobKey", label)

    # URL-extracted ID vs API id
    mismatches = []
    for j in jobs:
        api_id   = str(j.get("id", ""))
        url_id   = _extract_id_from_url(j.get("jobUrl", ""))
        if url_id and url_id != api_id:
            mismatches.append((api_id, url_id, j.get("jobName", "")))
    if mismatches:
        print(f"  !! API id != URL-extracted id: {len(mismatches)} jobs")
        for a, u, n in mismatches[:5]:
            print(f"     api_id={a}  url_id={u}  title={n!r}")
    else:
        print("  OK  API id matches URL-extracted id for all jobs")


def compare_snapshots(snap_a: list[dict], label_a: str,
                      snap_b: list[dict], label_b: str):
    """Match jobs by (jobName, companyName) across two snapshots, compare IDs."""
    def index_by_name(jobs):
        idx = {}
        for j in jobs:
            key = (j.get("jobName", "").strip().lower(),
                   j.get("companyName", "").strip().lower())
            idx.setdefault(key, []).append(str(j.get("id", "")))
        return idx

    idx_a = index_by_name(snap_a)
    idx_b = index_by_name(snap_b)

    common_keys = set(idx_a) & set(idx_b)

    stable     = 0  # same id both snapshots
    unstable   = 0  # same job name+company, different id
    unstable_examples = []

    for key in common_keys:
        ids_a = set(idx_a[key])
        ids_b = set(idx_b[key])
        if ids_a == ids_b:
            stable += 1
        else:
            unstable += 1
            if len(unstable_examples) < 5:
                unstable_examples.append((key, ids_a, ids_b))

    only_in_a = len(set(idx_a) - set(idx_b))
    only_in_b = len(set(idx_b) - set(idx_a))

    print(f"\n{'='*55}")
    print(f"  Snapshot A: {label_a}  ({len(snap_a)} jobs)")
    print(f"  Snapshot B: {label_b}  ({len(snap_b)} jobs)")
    print(f"{'='*55}")
    print(f"  Common jobs (matched by jobName+companyName): {len(common_keys)}")
    print(f"  ✓  Same ID both snapshots (stable):           {stable}")
    if unstable:
        print(f"  ✗  Different ID (UNSTABLE):                  {unstable}")
        for (name, company), ids_a, ids_b in unstable_examples:
            print(f"     job={name!r} | company={company!r}")
            print(f"       A: {ids_a}  →  B: {ids_b}")
    else:
        print("  ✓  No ID changes detected — IDs are stable!")
    print(f"  Only in A (removed):                         {only_in_a}")
    print(f"  Only in B (new):                             {only_in_b}")
    print()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--compare", action="store_true",
                        help="Compare the 2 most recent snapshots instead of fetching")
    args = parser.parse_args()

    if args.compare:
        snapshots = sorted(SNAPSHOT_DIR.glob("snapshot_*.json"))
        if len(snapshots) < 2:
            print(f"Need at least 2 snapshots in {SNAPSHOT_DIR}. Run without --compare first.")
            sys.exit(1)
        snap_a_path, snap_b_path = snapshots[-2], snapshots[-1]
        snap_a = load_snapshot(snap_a_path)
        snap_b = load_snapshot(snap_b_path)
        analyse_snapshot(snap_a, snap_a_path.name)
        analyse_snapshot(snap_b, snap_b_path.name)
        compare_snapshots(snap_a, snap_a_path.name, snap_b, snap_b_path.name)
    else:
        print(f"Fetching from {API_URL} ...")
        jobs = fetch_jobs()
        path = save_snapshot(jobs)
        print(f"Saved {len(jobs)} jobs → {path}")
        analyse_snapshot(jobs, path.name)
        print("\nChay lai sau vai tieng voi --compare de so sanh 2 snapshot.")


if __name__ == "__main__":
    main()
