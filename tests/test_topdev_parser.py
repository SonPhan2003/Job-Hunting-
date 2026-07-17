"""
Tests for RSC parsing functions in scraper/topdev.py.

Covers:
  - _extract_rsc_text   : unescape next_f push chunks
  - _build_ref_map      : parse hex-id ref definitions
  - _extract_jobs_raw   : brace-extract job objects
  - _resolve            : recursively resolve $ref pointers

Each function has a happy-path test and at least one error-path test that
asserts logger.warning is called and the function does not crash.
"""

import json
from unittest.mock import patch, call

import pytest

from scraper.topdev import (
    _extract_rsc_text,
    _build_ref_map,
    _extract_jobs_raw,
    _resolve,
)

# ── Helpers ──────────────────────────────────────────────────────────────────

def make_chunk(content: str) -> str:
    """Wrap a string in the next_f push format used by TopDev RSC."""
    return f'self.__next_f.push([1,{json.dumps(content)}])'


# ── _extract_rsc_text ────────────────────────────────────────────────────────

class TestExtractRscText:

    def test_happy_path_single_chunk(self):
        html = make_chunk("hello rsc")
        text, ok, fail = _extract_rsc_text(html)
        assert text == "hello rsc"
        assert ok == 1
        assert fail == 0

    def test_happy_path_multiple_chunks_joined(self):
        html = make_chunk("chunk one") + "\n" + make_chunk("chunk two")
        text, ok, fail = _extract_rsc_text(html)
        assert "chunk one" in text
        assert "chunk two" in text
        assert ok == 2
        assert fail == 0

    def test_no_chunks_raises_on_unrecognised_format(self):
        # Old behavior: returned ("", 0, 0). New behavior: raises — unknown format
        # must be loud so scraper fails fast rather than ingesting 0 jobs silently.
        with pytest.raises(RuntimeError, match="unrecognised RSC format"):
            _extract_rsc_text("<html>no rsc here</html>")

    def test_invalid_json_escape_logs_warning_and_continues(self):
        # \q is not a valid JSON escape → json.loads raises JSONDecodeError
        bad_chunk = 'self.__next_f.push([1,"invalid \\q escape"])'
        good_chunk = make_chunk("good content")
        html = good_chunk + "\n" + bad_chunk

        with patch("scraper.topdev.logger") as mock_log:
            text, ok, fail = _extract_rsc_text(html)

        assert ok == 1
        assert fail == 1
        assert "good content" in text
        # warning called once, message mentions the failing chunk index
        mock_log.warning.assert_called_once()
        warn_msg = mock_log.warning.call_args[0][0]
        assert "_extract_rsc_text" in warn_msg
        assert "chunk[1]" in warn_msg

    def test_all_bad_chunks_still_no_crash(self):
        bad = 'self.__next_f.push([1,"bad \\q"])\n' * 3
        with patch("scraper.topdev.logger"):
            text, ok, fail = _extract_rsc_text(bad)
        assert text == ""
        assert ok == 0
        assert fail == 3


# ── _build_ref_map ───────────────────────────────────────────────────────────

class TestBuildRefMap:

    def test_happy_path_object_ref(self):
        rsc = '7d:{"id":1,"name":"Acme"}\n'
        ref_map = _build_ref_map(rsc)
        assert ref_map["7d"] == {"id": 1, "name": "Acme"}

    def test_happy_path_string_ref(self):
        rsc = 'a2:"2024-01-01T00:00:00Z"\n'
        ref_map = _build_ref_map(rsc)
        assert ref_map["a2"] == "2024-01-01T00:00:00Z"

    def test_happy_path_array_ref(self):
        rsc = 'b3:["python","java"]\n'
        ref_map = _build_ref_map(rsc)
        assert ref_map["b3"] == ["python", "java"]

    def test_happy_path_multiple_refs(self):
        rsc = 'aa:{"x":1}\nbb:{"y":2}\n'
        ref_map = _build_ref_map(rsc)
        assert "aa" in ref_map
        assert "bb" in ref_map

    def test_invalid_json_falls_back_to_raw_string_and_logs_debug(self):
        # Deliberately malformed JSON value — still gets stored as raw string
        rsc = 'cc:{bad json}\n'
        with patch("scraper.topdev.logger") as mock_log:
            ref_map = _build_ref_map(rsc)
        # ref stored as raw string fallback
        assert ref_map.get("cc") == "{bad json}"
        # debug (not warning) logged
        mock_log.debug.assert_called_once()
        debug_msg = mock_log.debug.call_args[0][0]
        assert "_build_ref_map" in debug_msg
        assert "cc" in debug_msg

    def test_unrelated_lines_are_ignored(self):
        rsc = "this is not a ref definition\n1a:null\n"
        ref_map = _build_ref_map(rsc)
        # null is a valid JSON value
        assert ref_map.get("1a") is None
        assert len(ref_map) == 1


# ── _extract_jobs_raw ────────────────────────────────────────────────────────

# Minimal valid RSC job object
_VALID_JOB_RSC = (
    'a1:{"id":12345,"title":"Data Engineer","slug":"data-engineer",'
    '"company":"Acme","skills_str":"Python,SQL"}\n'
)


class TestExtractJobsRaw:

    def test_happy_path_single_job(self):
        jobs, ok, fail = _extract_jobs_raw(_VALID_JOB_RSC)
        assert ok == 1
        assert fail == 0
        assert len(jobs) == 1
        assert jobs[0]["id"] == 12345
        assert jobs[0]["title"] == "Data Engineer"

    def test_happy_path_deduplicates_same_id(self):
        rsc = _VALID_JOB_RSC + _VALID_JOB_RSC  # same job twice
        jobs, ok, fail = _extract_jobs_raw(rsc)
        assert ok == 1  # second occurrence skipped (seen_ids)
        assert len(jobs) == 1

    def test_happy_path_multiple_distinct_jobs(self):
        rsc = (
            'a1:{"id":1,"title":"Job One","slug":"job-one"}\n'
            'a2:{"id":2,"title":"Job Two","slug":"job-two"}\n'
        )
        jobs, ok, fail = _extract_jobs_raw(rsc)
        assert ok == 2
        assert fail == 0
        ids = {j["id"] for j in jobs}
        assert ids == {1, 2}

    def test_truncated_json_logs_warning_and_skips(self):
        # Brace-counting will mismatch → json.loads fails on empty/wrong slice
        rsc = 'b1:{"id":99999,"title":"Broken'  # JSON cut off
        with patch("scraper.topdev.logger") as mock_log:
            jobs, ok, fail = _extract_jobs_raw(rsc)
        assert ok == 0
        assert fail == 1
        assert jobs == []
        mock_log.warning.assert_called_once()
        warn_msg = mock_log.warning.call_args[0][0]
        assert "_extract_jobs_raw" in warn_msg
        assert "99999" in warn_msg

    def test_missing_slug_logs_warning(self):
        # JSON parses OK but "slug" key absent → counted as fail
        rsc = 'c1:{"id":55555,"title":"No Slug Job","company":"X"}\n'
        with patch("scraper.topdev.logger") as mock_log:
            jobs, ok, fail = _extract_jobs_raw(rsc)
        assert ok == 0
        assert fail == 1
        assert jobs == []
        mock_log.warning.assert_called_once()
        warn_msg = mock_log.warning.call_args[0][0]
        assert "missing" in warn_msg
        assert "55555" in warn_msg

    def test_empty_rsc_raises(self):
        # Old behavior: returned ([], 0, 0). New behavior: raises — no jobs found
        # must be loud so scraper fails fast rather than inserting 0 rows silently.
        with pytest.raises(RuntimeError, match="no valid 'jobs' array"):
            _extract_jobs_raw("")


# ── _resolve ─────────────────────────────────────────────────────────────────

class TestResolve:

    def test_plain_string_passthrough(self):
        assert _resolve("hello", {}) == "hello"

    def test_non_string_passthrough(self):
        assert _resolve(42, {}) == 42
        assert _resolve(None, {}) == None
        assert _resolve(True, {}) == True

    def test_resolves_dollar_ref_to_value(self):
        ref_map = {"7d": "Acme Corp"}
        assert _resolve("$7d", ref_map) == "Acme Corp"

    def test_resolves_nested_ref_in_dict(self):
        ref_map = {"c1": "Python"}
        obj = {"skill": "$c1", "count": 3}
        result = _resolve(obj, ref_map)
        assert result == {"skill": "Python", "count": 3}

    def test_resolves_nested_ref_in_list(self):
        ref_map = {"a1": "Hanoi", "a2": "HCM"}
        result = _resolve(["$a1", "$a2", "static"], ref_map)
        assert result == ["Hanoi", "HCM", "static"]

    def test_unresolved_ref_returns_original_value(self):
        # $missing not in ref_map → return the raw "$missing" string
        result = _resolve("$missing", {})
        assert result == "$missing"

    def test_chained_ref_resolution(self):
        # $a → $b → "final"
        ref_map = {"a": "$b", "b": "final"}
        assert _resolve("$a", ref_map) == "final"

    def test_depth_limit_prevents_infinite_loop(self):
        # Circular ref: $a → $b → $a → ...
        ref_map = {"a": "$b", "b": "$a"}
        # Must not raise RecursionError, returns whatever is at depth limit
        result = _resolve("$a", ref_map)
        assert isinstance(result, str)  # returns some string, not crashes

    def test_dollar_sign_alone_is_not_resolved(self):
        # "$" alone: starts with $ but len == 1 → passthrough
        assert _resolve("$", {"": "oops"}) == "$"

    def test_deeply_nested_structure(self):
        ref_map = {"skill_ref": ["Python", "SQL"]}
        job = {"title": "DE", "meta": {"skills": "$skill_ref"}}
        result = _resolve(job, ref_map)
        assert result["meta"]["skills"] == ["Python", "SQL"]
