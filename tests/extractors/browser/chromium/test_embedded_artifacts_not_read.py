"""debug.log of embedded Chromium: a log of which nothing is recognised is
reported (#233)."""
from __future__ import annotations

import time

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.embedded_artifacts import ChromiumEmbeddedArtifactsExtractor
from extractors.browser.chromium.embedded_artifacts._debuglog import parse_debuglog, parse_entry
from tests.fixtures.files_not_read import not_read_run  # noqa: F401 - a fixture

LOG = "Program Files/App/debug.log"
MESSAGE = '"loaded", source: https://a.example/main.js (1)\n'


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumEmbeddedArtifactsExtractor())
    run.copy = run.output_dir / "debug_p1_0.log"
    run.manifest({"extracted_path": run.copy.name, "logical_path": LOG})
    return run


def _assert_success(run) -> None:
    """As ``assert_success``; this extractor keeps no statistics of its runs."""
    assert run.run_log_warnings == [] and run.log.errors == [] and run.processing_log == []
    assert run.inventory == {LOG: ("ok", None)}
    assert run.result.status == "success"


@pytest.mark.parametrize("header", [
    "[0607/155418:INFO:CONSOLE(1)] ",
    "[0607/155418.123:INFO:CONSOLE(1)] ",
    # As Chromium writes the ids (base/logging.cc)
    "[1234:5678:0607/155418.123:INFO:CONSOLE(1)] ",
    "[0607/155418.123:1234:5678:INFO:CONSOLE(1)] ",
])
def test_every_form_of_the_header(run, header):
    entry = parse_entry(1, header + MESSAGE.rstrip())
    assert (entry.date_code, entry.time_code, entry.severity) == ("0607", "155418", "INFO")
    assert (entry.pid, entry.tid) == ((1234, 5678) if "1234" in header else (None, None))

    run.copy.write_text(header + MESSAGE)
    _assert_success(run.ingest())
    assert run.values("SELECT url FROM urls") == ["https://a.example/main.js"]


@pytest.mark.parametrize("content", ["", "\n \r\n", "[0607/155418:ERROR:a.cc(1)] no address\n"])
def test_a_log_without_an_address_is_no_fault(run, content):
    run.copy.write_text(content)
    _assert_success(run.ingest())
    assert run.rows("SELECT browser, artifact_type FROM browser_cache_inventory") == [("chromium_embedded", "debug_log")]


@pytest.mark.parametrize("content", [
    b"2026-01-01 loaded https://a.example/\n", b"\x00" * 100, b"\xff\xfe[\x000\x00",
], ids=["text", "zeros", "utf16"])
def test_a_log_of_which_nothing_is_recognised(run, content):
    run.copy.write_bytes(content)
    run.ingest()
    [error] = run.log.errors
    assert error == f"Failed to ingest {LOG} (copy {run.copy}): no log entry recognised"
    assert run.processing_log == [f"ERROR {error}"]
    assert run.inventory == {LOG: ("error", "no log entry recognised")}
    assert run.result.status == "partial" and run.result.counts["failed_files"] == 1
    with pytest.raises(PartNotRead):
        parse_debuglog(run.copy)


def test_text_before_the_first_entry_is_named_and_no_fault(run):
    """A log can be cut off at its start."""
    run.copy.write_text("cut https://b.example/\n\nmore\n[0607/155418:INFO:CONSOLE(1)] " + MESSAGE)
    run.ingest()
    assert run.run_log_warnings == [] and run.log.errors == [] and run.result.status == "success"
    assert run.inventory == {LOG: ("ok", "2 line(s) before the first log entry not read")}
    assert run.values("SELECT url FROM urls") == ["https://a.example/main.js"]


def test_a_byte_order_mark_is_no_fault(run):
    run.copy.write_text("[0607/155418:INFO:CONSOLE(1)] " + MESSAGE, encoding="utf-8-sig")
    _assert_success(run.ingest())
    assert run.values("SELECT url FROM urls") == ["https://a.example/main.js"]


@pytest.mark.parametrize("line", [
    f"[{'1' * 5000}:1:0607/155418:INFO:a.cc(1)] text",
    f"[0607/155418:1:{'1' * 5000}:INFO:a.cc(1)] text",
    f"[0607/155418:INFO:CONSOLE(1)] \"x\", source: https://b.example/ ({'1' * 5000})",
])
def test_a_number_of_any_length_does_not_cost_the_log(run, line):
    run.copy.write_text("[0607/155418:INFO:CONSOLE(1)] " + MESSAGE + line + "\n")
    _assert_success(run.ingest())
    assert "https://a.example/main.js" in run.values("SELECT url FROM urls")


def test_a_long_run_of_spaces_takes_no_time():
    """A page writes such a text with console.log; it took half an hour."""
    header = "[0607/155418:INFO:CONSOLE(1)] "
    start = time.perf_counter()
    entry = parse_entry(1, header + " " * 1_000_000 + "x, source: https://a.example/ (1)")
    assert parse_entry(1, header + " " * 1_000_000 + "x").console_source_url is None
    assert entry.console_source_url == "https://a.example/"
    assert time.perf_counter() - start < 5


def test_one_log_does_not_cost_the_other(run):
    run.copy.write_text("no log\n")
    good = run.output_dir / "good.log"
    good.write_text("[0607/155418:INFO:CONSOLE(1)] " + MESSAGE)
    run.manifest(
        {"extracted_path": run.copy.name, "logical_path": LOG},
        {"extracted_path": good.name, "logical_path": "App2/debug.log"},
    )
    run.ingest()
    assert run.result.status == "partial"
    assert run.inventory == {LOG: ("error", "no log entry recognised"), "App2/debug.log": ("ok", None)}
    assert run.values("SELECT url FROM urls") == ["https://a.example/main.js"]
