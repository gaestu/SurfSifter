"""Chromium Bookmarks: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import json
import tracemalloc

import pytest

from extractors._shared.extraction_warnings import ExtractionWarningCollector
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.bookmarks import ChromiumBookmarksExtractor
from extractors.browser.chromium.bookmarks._parser import parse_bookmarks_json
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

DEFAULT = "Users/A/AppData/Local/Google/Chrome/User Data/Default/Bookmarks"
WHAT = "Chromium Bookmarks"
ADDED = "13300000000000000"


def _url(number: int, **changes) -> dict:
    return {"type": "url", "id": str(number), "name": f"B{number}", "date_added": ADDED,
            "url": f"https://b{number}.example/", **changes}


def _folder(name: str, *children, **changes) -> dict:
    return {"type": "folder", "id": "0", "name": name, "date_added": ADDED, "children": list(children), **changes}


def _roots(**changes) -> dict:
    return {
        "bookmark_bar": _folder("Bar", _url(1), _folder("Inner", _url(2))),
        "other": _folder("Other", _url(3)),
        "synced": _folder("Mobile"),
        **changes,
    }


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumBookmarksExtractor())
    run.copy = run.output_dir / "chrome_Default_Bookmarks"
    run.manifest({"local_filename": run.copy.name, "source_path": DEFAULT})
    return run


def _write(run, data) -> None:
    run.copy.write_text(json.dumps(data))


def _urls(run) -> list:
    return [url for url in run.values("SELECT url FROM bookmarks") if url]


ALL = [f"https://b{n}.example/" for n in (1, 2, 3)]


@pytest.mark.parametrize("roots, urls", [
    (_roots(), ALL),
    (_roots(bookmark_bar=_folder("Bar"), other=_folder("Other")), []),
    ({"bookmark_bar": _folder("Bar", _url(1))}, ALL[:1]),
    (_roots(sync_transaction_version="5", meta_info={"power_bookmark": "x"}, empty={}), ALL),
    (_roots(synced={}), ALL),
], ids=["all", "no_bookmark", "one_root", "entries_that_are_no_folders", "empty_root"])
def test_a_file_without_a_fault(run, roots, urls):
    _write(run, {"roots": roots, "version": 1})
    run.ingest().assert_success(DEFAULT)
    assert _urls(run) == urls
    # Every row is a bookmark or a folder of the file
    assert run.rows("SELECT * FROM bookmarks WHERE bookmark_type NOT IN ('url', 'folder')") == []


def test_the_folders_of_a_fork_are_read(run):
    """Opera keeps the speed dials and the trash under an entry of its own."""
    _write(run, {"version": 1, "roots": _roots(
        custom_root={"speedDial": _folder("Speed Dial", _url(4)), "trash": _folder("Trash", _url(5))},
        extra=_folder("Extra", _url(6)),
    )})
    run.ingest().assert_success(DEFAULT)
    assert dict(run.rows("SELECT url, folder_path FROM bookmarks WHERE url LIKE 'https://b%'")) == {
        ALL[0]: "Bookmarks Bar/Bar", ALL[1]: "Bookmarks Bar/Bar/Inner", ALL[2]: "Other Bookmarks/Other",
        "https://b4.example/": "custom_root/speedDial/Speed Dial",
        "https://b5.example/": "custom_root/trash/Trash",
        "https://b6.example/": "extra/Extra",
    }


@pytest.mark.parametrize("roots, urls, reason", [
    (_roots(other=5), ALL[:2], "folder Other Bookmarks not read: it is a number, not an object"),
    (_roots(custom_root={"speedDial": {"items": [1]}}), ALL,
     "folder custom_root/speedDial not read: it is an object without children"),
    (_roots(mystery={"a": 1}), ALL, "folder mystery not read: it is an object without children"),
    (_roots(mystery={"a": 1, "meta_info": {"b": 1}}), ALL, "folder mystery not read: it is an object without children"),
    (_roots(other=_folder("Other", 5, _url(3))), ALL,
     "bookmarks: 1 record(s) not read, the first: the entry is a number, not an object"),
    (_roots(other=_folder("Other", children={"a": 1})), ALL[:2],
     "bookmarks: 1 content(s) of a folder not read, the first: TypeError: children is an object, not a list"),
    (_roots(other=_folder("Other", _url(3, name=7))), ALL,
     "bookmarks: 1 value(s) of kept record(s) not read, the first: TypeError: name is a number, not a text"),
    (_roots(other=_folder("Other", _url(3, date_added="soon"))), ALL,
     "bookmarks: 1 value(s) of kept record(s) not read, the first: ValueError: date_added: the value is no integer"),
    (_roots(other=_folder("Other", _url(3, type=None))), ALL,
     "bookmarks: 1 value(s) of kept record(s) not read, the first: ValueError: a bookmark has no type"),
    (_roots(other=_folder("Other", _url(3), _url(4, url=None))), ALL,
     "bookmarks: 1 value(s) of kept record(s) not read, the first: ValueError: a bookmark has no url"),
], ids=["root", "inner_root", "unknown_root", "unknown_root_meta_info", "entry", "children", "name", "time", "no_type", "no_url"])
def test_a_part_that_cannot_be_read(run, roots, urls, reason):
    _write(run, {"roots": roots, "version": 1})
    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, reason)
    assert _urls(run) == urls
    assert run.values("SELECT url FROM urls") == urls


def test_one_file_does_not_cost_the_other(run):
    other = DEFAULT.replace("Default", "Profile 1")
    bad = run.output_dir / "bad"
    bad.write_text('{"roots": 5}')
    _write(run, {"roots": _roots()})
    run.manifest(
        {"local_filename": bad.name, "source_path": other, "profile": "Profile 1"},
        {"local_filename": run.copy.name, "source_path": DEFAULT},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory == {other: ("error", "roots is a number, not an object"), DEFAULT: ("ok", None)}
    assert _urls(run) == ALL


def _nested(depth: int) -> dict:
    folder = _folder("x" * 1000, _url(1))
    for _ in range(depth):
        folder = _folder("x" * 1000, folder, _url(1))
    return folder


@pytest.mark.parametrize("roots, records", [
    # A long name above many folders, a long key of a root, folders one inside
    # the other, and a schema warning for every entry
    ({"other": _folder("y" * 100_000, *[_folder("f")] * 3000)}, 3001),
    ({"x" * 100_000: {f"i{n}": _folder("f") for n in range(3000)}}, 3000),
    ({"other": _nested(800)}, 1602),
    ({"other": _folder("y" * 100_000, *[_url(1, new=1, meta_info={"new": 1})] * 3000)}, 3001),
    ({"other": _folder("y", _url(1, id="i" * 100_000, **{f"new{n}": 1 for n in range(3000)}))}, 2),
    ({"other": _folder("y", _url(1, id=["i"] * 100_000, **{f"new{n}": 1 for n in range(3000)}))}, 2),
], ids=["name", "key", "nested", "warnings", "id", "id_list"])
def test_the_paths_of_the_folders_are_not_kept_together(roots, records):
    """Together the paths take 300 MB and more, the file 1 MB at most."""
    collector = ExtractionWarningCollector(extractor_name="x", run_id="x", evidence_id=1)
    tracemalloc.start()
    try:
        assert sum(1 for _ in parse_bookmarks_json({"roots": roots}, warning_collector=collector)) == records
        # As they are written at the end of the run
        json.dumps(collector.to_dicts())
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert peak < 30_000_000


@pytest.mark.parametrize("content, note", [
    ('{"version": 1}', "the file has no entry roots"),
    ('{"roots": {}}', "the entry roots holds no folder"),
    ('{"roots": {"other": {}}}', "the entry roots holds no folder"),
    ('{"roots": []}', "roots is a list, not an object"),
    ('{"roots": {"other": 5}}', "folder Other Bookmarks not read: it is a number, not an object"),
    ("[]", "the content of the file is a list, not an object"),
    ("{", "Expecting property name"),
    ("", "Expecting value"),
])
def test_a_file_of_which_nothing_is_read(run, content, note):
    run.copy.write_text(content)
    run.ingest().assert_file_failed(DEFAULT, run.copy, note)
    assert _urls(run) == []


def test_without_the_collector_the_parser_is_strict():
    with pytest.raises(PartNotRead, match="date_added"):
        list(parse_bookmarks_json({"roots": _roots(other=_folder("Other", _url(3, date_added="soon")))}))


def test_texts_sqlite_cannot_store(run):
    _write(run, {"roots": _roots(other=_folder("Other", _url(3, name="a\ud800")))})
    run.ingest().assert_success(DEFAULT)
    assert run.values("SELECT title FROM bookmarks WHERE url = 'https://b3.example/'") == ["a\\ud800"]


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    _write(run, {"roots": _roots(**{f"x\n{FORGED}\x1b[31m": {"a": 1}})})
    assert_one_line_in_every_log(run, "without children")
