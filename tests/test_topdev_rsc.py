"""
Tests for TopDev RSC format handling.

Two RSC formats:
  legacy:     body has self.__next_f.push([1,"..."]) wrappers
  raw stream: body IS the RSC stream (hex_id:value lines, jobs as React prop)

Fixture notes
─────────────
tests/fixtures/topdev_rsc_real_envelope_2jobs.txt:
  Fetched from TopDev live on 2026-07-17. Contains:
    • verbatim: RSC header line + the React element wrapper
      (["$","$L20",null,{"jobs":[...]}]) copied byte-for-byte from the server
    • re-encoded: the job dicts inside that wrapper were parsed and re-serialised
      via json.dumps(default separators=', '/': '). All 47 keys preserved —
      confirmed by key comparison against live response. Whitespace/ordering
      may differ from original compact JSON.
  Size reduction comes from keeping 2 of 15 jobs and 1 React element instead
  of the full 885KB/~3000-line RSC stream. json.dumps does NOT reduce size;
  the claim "to keep file size manageable" referred to the job-count truncation.
  This fixture guards against REGRESSIONS in known-good format.
  It does NOT catch format changes — production catches those via RuntimeError
  propagating to exit(1).

legacy (LEGACY_HTML below):
  SYNTHETIC — no real sample exists. TopDev switched to raw-stream format
  around 2026-07-16 10:00 VN before this test file was created, so we no
  longer have access to a real __next_f.push response. The fixture is minimal
  and uses compact separators to match the _JOB_START regex exactly
  (which expects no spaces after ':' or ',').

multi-occurrence (RAW_STREAM_MULTI below):
  SYNTHETIC — tests occurrence-ordering logic (M3). The first "jobs":[ array
  uses a job id from the real fixture; the second is a decoy placeholder.
  This is explicitly about logic, not format fidelity.
"""
import json
import re
from pathlib import Path

import pytest
from loguru import logger

from scraper.topdev import (
    _extract_jobs_raw,
    _extract_rsc_text,
    TopDevScraper,
)

# ── Loguru → caplog bridge ────────────────────────────────────────
# loguru does not propagate to stdlib logging; this fixture routes
# loguru messages through caplog so warning assertions work.

@pytest.fixture
def caplog(caplog):
    handler_id = logger.add(caplog.handler, format="{message}", level=0)
    yield caplog
    logger.remove(handler_id)


# ── Fixtures ──────────────────────────────────────────────────────

_FIXTURES_DIR = Path(__file__).parent / "fixtures"

# Real raw-stream fixture (2 jobs from live TopDev, fetched 2026-07-17)
RAW_STREAM_REAL: str = (_FIXTURES_DIR / "topdev_rsc_real_envelope_2jobs.txt").read_text(encoding="utf-8")

# Real job ids and titles baked into the fixture above (used in assertions)
_REAL_JOB_0_ID = "2120123"
_REAL_JOB_0_TITLE = "Senior .NET / C# Backend Developer"
_REAL_JOB_0_LOCATION = "Thành phố Hồ Chí Minh"  # from address_region_list

# Garbage — triggers the "unrecognised format" raise.
GARBAGE = "This is not an RSC response at all.\nNo hex lines, no next_f."

# ── SYNTHETIC: legacy format (no real sample available) ──────────
# Must use compact separators — _JOB_START regex expects:  hex_id:{"id":N,"title":"
_LEGACY_JOB = {
    "id": 99001,
    "title": "Kỹ sư Dữ liệu",
    "slug": "ky-su-du-lieu-99001",
    "owned_id": 1,
    "company": {"id": 1, "display_name": "TestCo"},
    "addresses": [{"city": "Hà Nội"}],
    "is_salary_visible": False,
    "salary": None,
    "published": {"date": "01-07-2026"},
    "skills_str": "Python, SQL",
    "job_levels_str": "Junior",
    "job_types_str": "In Office",
    "experiences_str": "1-2 years",
    "contract_types_str": "Fulltime",
    "status_display": "Open",
    "detail_url": "https://topdev.vn/detail-jobs/ky-su-du-lieu-99001",
}
_LEGACY_LINE = "1a:" + json.dumps(_LEGACY_JOB, ensure_ascii=False, separators=(",", ":"))
LEGACY_HTML = (
    "<html><script>"
    "self.__next_f.push([1," + json.dumps(_LEGACY_LINE) + "])"
    "</script></html>"
)

# ── SYNTHETIC: multi-occurrence fixture (tests M3 gap) ───────────
# Two "jobs":[ arrays in one RSC body.
# [0] = real job (2120123), the correct main list.
# [1] = decoy with a DIFFERENT title — if last is chosen instead of first,
#       assertions on title will fail and expose the regression.
_REAL_JOB_MINIMAL = {
    "id": 2120123,
    "title": "Senior .NET / C# Backend Developer",
    "slug": "senior-net-c-backend-developer-clearstone-software",
    "owned_id": 96948,
    "company": {"id": 96948, "display_name": "Clearstone Software"},
    "addresses": {"address_region_list": "Thành phố Hồ Chí Minh"},
    "is_salary_visible": False,
    "salary": None,
    "published": {"date": "10-07-2026"},
    "skills_str": "ASP.NET, C#, SQL",
    "job_levels_str": "Senior",
    "job_types_str": "Hybrid, In Office",
    "experiences_str": "5 years",
    "contract_types_str": "Fulltime",
    "status_display": "Open",
    "detail_url": "https://topdev.vn/detail-jobs/senior-net-c-backend-developer-clearstone-software-2120123",
}
_DECOY_JOB = dict(_REAL_JOB_MINIMAL)
_DECOY_JOB["id"] = 99999
_DECOY_JOB["title"] = "DECOY — should NOT be returned"
_DECOY_JOB["slug"] = "decoy-99999"

RAW_STREAM_MULTI = (
    '0:["topdev_page_id"]\n'
    '["$","$L20",null,{"jobs":' + json.dumps([_REAL_JOB_MINIMAL], ensure_ascii=False) + '}]\n'
    '["$","$L21",null,{"jobs":' + json.dumps([_DECOY_JOB], ensure_ascii=False) + '}]\n'
)


# ── Helpers ───────────────────────────────────────────────────────

_SCRAPER = TopDevScraper()
_EMPTY_REF_MAP: dict = {}
_EMPTY_COMPANY_MAP: dict = {}


def _make_job(**overrides) -> dict:
    job = dict(_LEGACY_JOB)
    job.update(overrides)
    return job


# ── _extract_rsc_text ─────────────────────────────────────────────

def test_extract_rsc_text_legacy():
    rsc, n_ok, n_fail = _extract_rsc_text(LEGACY_HTML)
    assert n_ok == 1
    assert n_fail == 0
    assert '"Kỹ sư Dữ liệu"' in rsc
    assert "1a:" in rsc


def test_extract_rsc_text_raw_stream_real():
    """Real fixture: body is returned as-is, no processing errors."""
    rsc, n_ok, n_fail = _extract_rsc_text(RAW_STREAM_REAL)
    assert rsc == RAW_STREAM_REAL
    assert _REAL_JOB_0_TITLE in rsc


def test_extract_rsc_text_garbage_raises():
    with pytest.raises(RuntimeError, match="unrecognised RSC format"):
        _extract_rsc_text(GARBAGE)


# ── _extract_jobs_raw ─────────────────────────────────────────────

def test_extract_jobs_raw_legacy():
    rsc, _, _ = _extract_rsc_text(LEGACY_HTML)
    jobs, n_ok, n_fail = _extract_jobs_raw(rsc)
    assert n_ok == 1
    assert n_fail == 0
    assert jobs[0]["title"] == "Kỹ sư Dữ liệu"
    assert jobs[0]["slug"] == "ky-su-du-lieu-99001"


def test_extract_jobs_raw_real_fixture():
    """Real fixture: parses correctly, first job matches known ids."""
    jobs, n_ok, n_fail = _extract_jobs_raw(RAW_STREAM_REAL)
    assert n_ok == 2
    assert n_fail == 0
    assert str(jobs[0]["id"]) == _REAL_JOB_0_ID
    assert jobs[0]["title"] == _REAL_JOB_0_TITLE


def test_extract_jobs_raw_picks_first_occurrence():
    """Occurrence-ordering: when multiple jobs arrays exist, FIRST valid is chosen.

    RAW_STREAM_MULTI has [0]=real job, [1]=decoy job. Correct code must return
    the real job. Mutant that picks last (M3) would return the decoy → RED.
    """
    jobs, n_ok, n_fail = _extract_jobs_raw(RAW_STREAM_MULTI)
    assert n_ok == 1
    assert jobs[0]["title"] == "Senior .NET / C# Backend Developer"
    assert jobs[0]["title"] != "DECOY — should NOT be returned"


def test_extract_jobs_raw_garbage_raises():
    with pytest.raises(RuntimeError, match="no valid 'jobs' array"):
        _extract_jobs_raw(GARBAGE)


# ── Mutation tests ────────────────────────────────────────────────

def test_mutation_corrupt_raw_stream_is_detected():
    """Corrupt fixture so 'jobs':[ disappears → must raise, not return []."""
    corrupted = RAW_STREAM_REAL.replace('"jobs":[', '"_jobs":[')
    assert '"jobs":[' not in corrupted, "Mutation did not apply"
    with pytest.raises(RuntimeError, match="no valid 'jobs' array"):
        _extract_jobs_raw(corrupted)


# ── _normalise addresses ──────────────────────────────────────────

def test_normalise_addresses_list():
    """Legacy: addresses is a list of dicts → extract city field."""
    job = _make_job(addresses=[{"city": "Hà Nội"}, {"city": "HCM"}])
    result = _SCRAPER._normalise(job, _EMPTY_REF_MAP, _EMPTY_COMPANY_MAP)
    assert result["raw_data"]["location"] == "Hà Nội, HCM"


def test_normalise_addresses_dict_real_key():
    """Raw stream: addresses dict with address_region_list → location extracted."""
    job = _make_job(addresses={"address_region_list": "Thành phố Hồ Chí Minh"})
    result = _SCRAPER._normalise(job, _EMPTY_REF_MAP, _EMPTY_COMPANY_MAP)
    assert result["raw_data"]["location"] == "Thành phố Hồ Chí Minh"


def test_normalise_addresses_real_fixture_job(caplog):
    """End-to-end: first job from real fixture normalises to expected location."""
    jobs, _, _ = _extract_jobs_raw(RAW_STREAM_REAL)
    ref_map = {}  # real fixture has no $refs in job dicts
    result = _SCRAPER._normalise(jobs[0], ref_map, _EMPTY_COMPANY_MAP)
    assert result["raw_data"]["location"] == _REAL_JOB_0_LOCATION


def test_normalise_addresses_unknown_shape_warns_no_crash(caplog):
    """Unrecognised addresses shape → WARNING logged, no exception, location empty.

    The warning is the safety mechanism — removing it would be a silent regression.
    This test keeps that mechanism visible.
    """
    job = _make_job(addresses="some unexpected string")
    result = _SCRAPER._normalise(job, _EMPTY_REF_MAP, _EMPTY_COMPANY_MAP)
    assert result["raw_data"]["location"] == ""
    assert any("unrecognised shape" in r.message for r in caplog.records)
