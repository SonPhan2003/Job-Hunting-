"""
Regression test: scraper responses must never produce mojibake.

Root cause of past bug: requests defaults to ISO-8859-1 when Content-Type
has no charset declaration (e.g. text/x-component from TopDev /jobs/search).
Vietnamese UTF-8 bytes then get misread as Latin-1, producing sequences like
'ChuyÃªn viÃªn' instead of 'Chuyên viên'.

Detection pattern: '[\\xC0-\\xFF][\\x80-\\xBF]'
  A Latin-1 character (0xC0-0xFF) followed immediately by a UTF-8
  continuation byte lookalike (0x80-0xBF). This pattern never occurs in
  correct Vietnamese text but is the signature of every mojibake case:
    ê (U+00EA, UTF-8: C3 AA) → Ã (C3) + ª (AA)  → matches
    ấ (U+1EA5, UTF-8: E1 BA A5) → á (E1) + º (BA) → matches
  Correct Vietnamese Ã (in NHÃN, MÃ etc.) is NOT followed by 0x80-0xBF
  so it does NOT trigger false positives.
"""
import re
from unittest.mock import MagicMock, PropertyMock, patch

MOJIBAKE_RE = re.compile(r"[\xc0-\xff][\x80-\xbf]")


def _make_response(content: bytes) -> MagicMock:
    """Simulate a requests.Response with ISO-8859-1 default (no charset in CT).

    `.text` is a PropertyMock that decodes `content` using the current value of
    `.encoding` at read-time — matching how requests.Response.text actually works.
    This means a scraper that sets resp.encoding='utf-8' before reading .text
    will get clean UTF-8 text, while one that reads .text first (or never sets
    encoding) will get ISO-8859-1 mojibake.
    """
    resp = MagicMock()
    resp.content = content
    resp.headers = {"content-type": "text/x-component"}
    resp.status_code = 200
    resp.raise_for_status = MagicMock()
    resp.encoding = "ISO-8859-1"

    # text is a property that decodes content using the current encoding,
    # so setting resp.encoding before reading resp.text produces correct output.
    type(resp).text = PropertyMock(
        side_effect=lambda: content.decode(resp.encoding)
    )
    return resp


def test_base_get_forces_utf8(tmp_path):
    """BaseScraper._get() must set resp.encoding = 'utf-8' before returning."""
    from scraper.base import BaseScraper

    class _Scraper(BaseScraper):
        source = "test"
        def get_job_urls(self, **kw): return []
        def parse_job(self, url): return None

    scraper = _Scraper()
    fake_resp = _make_response("Kỹ sư".encode("utf-8"))

    with patch.object(scraper.session, "get", return_value=fake_resp):
        result = scraper._get("https://example.com")

    assert result.encoding == "utf-8", (
        "BaseScraper._get() must set resp.encoding='utf-8' — "
        "endpoints without charset declaration default to ISO-8859-1"
    )


def test_topdev_fetch_forces_utf8():
    """topdev._fetch() must set resp.encoding = 'utf-8'."""
    fake_resp = _make_response("Chuyên viên".encode("utf-8"))

    with patch("requests.get", return_value=fake_resp):
        from scraper.topdev import _fetch
        result = _fetch("https://example.com")

    assert result.encoding == "utf-8"


def test_no_mojibake_in_vietnamese_titles():
    """After encoding fix, Vietnamese titles must not contain mojibake sequences."""
    samples = [
        "Chuyên viên tư vấn giải pháp",
        "Kỹ thuật viên AI",
        "Trưởng phòng Kỹ thuật",
        "NHÂN VIÊN KINH DOANH",
        "Lập trình viên Back-end",
    ]
    fake_resp = _make_response("\n".join(samples).encode("utf-8"))

    with patch("requests.get", return_value=fake_resp):
        from scraper.topdev import _fetch
        result = _fetch("https://example.com")

    assert not MOJIBAKE_RE.search(result.text), (
        f"Mojibake detected in resp.text: {result.text!r}\n"
        "Check that resp.encoding='utf-8' is set in _fetch()"
    )
