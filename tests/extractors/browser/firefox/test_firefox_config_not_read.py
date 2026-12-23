"""Firefox Browser Config: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import random
import struct

import pytest

from extractors.browser.firefox import _parsers as firefox_parsers
from extractors.browser.firefox._parsers import MAX_MOZLZ4_JSON_BYTES
from extractors.browser.firefox._patterns import extract_profile_from_path
from extractors.browser.firefox.config import FirefoxConfigExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    mozlz4,
    not_read_run,
)

FOLDER = "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/a.default"
PREFS = f"{FOLDER}/prefs.js"
SEARCH = f"{FOLDER}/search.json.mozlz4"
WHAT = "Firefox Browser Config"
MB = 1024 * 1024
PAGE = 'user_pref("browser.startup.page", 3);\n'
USER_ENGINE = {"id": "1", "_name": "Case", "_loadPath": "[user]", "_metaData": {}, "_urls": []}
GOOGLE = {"id": "google", "_name": "Google", "_isConfigEngine": True}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxConfigExtractor())
    run.prefs, run.search = run.output_dir / "prefs.js", run.output_dir / "search.json.mozlz4"

    def files(prefs=None, search=None):
        entries = []
        for copy, path, file_type, content in (
            (run.prefs, PREFS, "prefs_js", prefs), (run.search, SEARCH, "search_json", search),
        ):
            if content is not None:
                copy.write_bytes(content if isinstance(content, bytes) else content.encode())
                entries.append({
                    "extracted_path": copy.name, "logical_path": path, "file_type": file_type, "browser": "firefox",
                })
        run.manifest(*entries)
        return run.ingest()

    run.files = files
    return run


def _keys(run) -> list:
    return run.values("SELECT config_key FROM browser_config")


@pytest.mark.parametrize("text, keys", [
    ("// a comment\n" + PAGE, ["startup_page"]),
    # Not on the list of preferences that are stored
    (PAGE + 'user_pref("some.other", "x");\n', ["startup_page"]),
    ('user_pref("some.other", "x");\n', []),
    ("", []),
    ("// Mozilla User Preferences\n\n", []),
    # An empty statement
    (PAGE.replace(";", ";;") + ";\n; // a comment\n", ["startup_page"]),
])
def test_preferences_without_a_fault(run, text, keys):
    run.files(text).assert_success(PREFS)
    assert _keys(run) == keys


def test_a_statement_that_cannot_be_read(run):
    run.files(f"{PAGE}user_pref(;\nuser_pref(\"a\", );\n").assert_partial(
        WHAT, PREFS, run.prefs,
        "preferences: 2 statement(s) not read, the first: "
        "the statement in line 2 is no user_pref with a name and a value",
    )
    assert _keys(run) == ["startup_page"]


@pytest.mark.parametrize("text", [
    "no preferences\n",
    'user_pref("some.other", "x");\nuser_pref(;\n',
], ids=["none", "none_stored"])
def test_preferences_of_which_no_row_comes(run, text):
    run.files(text).assert_file_failed(PREFS, run.prefs, "preferences: 1 statement(s) not read")


def test_only_the_files_of_the_profile_are_settings_of_the_browser(run):
    """An add-on has files of the same name in its folder; Firefox's own file can have ``pref(`` too."""
    text = PAGE + 'pref("extensions.x.a", 1);\nsticky_pref("b", 2);\nvar x = 1;\n'
    path = f"{FOLDER}/extensions/x@y/defaults/preferences/prefs.js"
    run.prefs.write_text(text)
    run.manifest({
        "extracted_path": run.prefs.name, "logical_path": path, "file_type": "prefs_js", "browser": "firefox",
        "profile": extract_profile_from_path(path),
    })
    run.ingest().assert_success(path)
    assert _keys(run) == ["startup_page"]
    # One of the browser that is damaged is counted there too
    run.prefs.write_text(text + 'user_pref("network.proxy.http", "bad;\n')
    run.ingest()
    assert run.inventory[path][1].startswith("preferences: 1 statement(s) not read")
    run.files(text).assert_partial(
        WHAT, PREFS, run.prefs, "preferences: 3 statement(s) not read, the first: "
        "the statement in line 2 is no user_pref with a name and a value",
    )


def test_a_profile_below_a_folder_named_extensions(run):
    path = "/D/extensions/FirefoxPortable/Data/profile/prefs.js"
    run.prefs.write_bytes(b"\x00" * 50)
    run.manifest({
        "extracted_path": run.prefs.name, "logical_path": path, "file_type": "prefs_js", "browser": "firefox",
        "profile": "profile",
    })
    run.ingest().assert_file_failed(path, run.prefs, "preferences: 1 statement(s) not read")


def test_a_file_made_of_one_stored_preference(run):
    run.files(PAGE * 100_000)
    status, note = run.inventory[PREFS]
    assert status == "partial" and "statement(s) not read, the first: ValueError: " in note
    assert len(_keys(run)) < 100_000


def test_a_write_that_fails_takes_back_the_rows_of_its_file(run):
    run.evidence_db.execute(
        "CREATE TEMP TRIGGER fail BEFORE INSERT ON main.browser_config WHEN NEW.config_key = 'download_directory' "
        "BEGIN SELECT RAISE(ABORT, 'rejected by test'); END"
    )
    run.files(PAGE + 'user_pref("browser.download.dir", "/a");\n', _search([USER_ENGINE]))
    assert run.inventory == {PREFS: ("error", "rejected by test"), SEARCH: ("ok", None)}
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert _keys(run) == ["search_default_engine", "search_engine_added"]


def test_an_emoji_firefox_writes_as_two_escapes(run):
    """Up to v0.5.1-beta one such value ended the ingestion of all files."""
    run.files('user_pref("browser.download.dir", "/a/\\uD83D\\uDE00 \\uD800");\n').assert_success(PREFS)
    assert run.values("SELECT config_value FROM browser_config") == ["/a/\U0001F600 \\ud800"]


def _search(engines, meta=None, **more) -> bytes:
    return mozlz4({"version": 14, "engines": engines, "metaData": {} if meta is None else meta, **more})


@pytest.mark.parametrize("engines", [[], [GOOGLE], [GOOGLE, USER_ENGINE]])
def test_search_engines_without_a_fault(run, engines):
    run.files(search=_search(engines)).assert_success(SEARCH)


@pytest.mark.parametrize("content, reason, keys", [
    (_search([5, USER_ENGINE]),
     "search engines: 1 engine(s) not read, the first: the engine is a number, not an object",
     ["search_default_engine", "search_engine_added"]),
    (_search([{**USER_ENGINE, "_name": 5}]),
     "search engines: 1 value(s) of kept engine(s) not read, the first: _name is a number, not a text",
     ["search_default_engine", "search_engine_added"]),
    # No row that says that no default is set
    (_search([USER_ENGINE], {"defaultEngineId": 5}),
     "default engine not read: metaData.defaultEngineId is a number, not a text", ["search_engine_added"]),
])
def test_a_part_of_the_search_engines(run, content, reason, keys):
    run.files(search=content).assert_partial(WHAT, SEARCH, run.search, reason)
    assert _keys(run) == keys


@pytest.mark.parametrize("content", [
    mozlz4({"version": 14}), mozlz4({"engines": 5}), mozlz4(b"{"), mozlz4(b"[" * 200_000), b"", b"no lz4",
    b"mozLz40\x00" + struct.pack("<I", 0xFFFFFFFF) + b"\x00" * 50,
], ids=["no_engines", "engines", "broken", "deep", "empty", "text", "size"])
def test_search_engines_of_which_nothing_is_read(run, content):
    run.files(PAGE, content)
    assert run.inventory[SEARCH][0] == "error" and run.inventory[PREFS] == ("ok", None)
    [error] = run.log.errors
    assert SEARCH in error and run.search.name in error
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert _keys(run) == ["startup_page"]


@pytest.mark.parametrize("change, what", [
    ({"_urls": [{"params": [{"name": "q", "value": 5}]}]}, "params.value is a number, not a text"),
    ({"_urls": [{"params": [7]}]}, "an entry of params is a number, not an object"),
    ({"_urls": [{"type": 5}]}, "_urls.type is a number, not a text"),
    ({"_urls": [7]}, "an entry of _urls is a number, not an object"),
    ({"_metaData": {"hidden": 1}}, "_metaData.hidden is a number, not true or false"),
    ({"_metaData": {"user-installed": "x"}}, "_metaData.user-installed is a text, not true or false"),
    ({"_isAppProvided": 1}, "_isAppProvided is a number, not true or false"),
])
def test_each_value_that_is_read_of_an_engine(run, change, what):
    run.files(search=_search([{**USER_ENGINE, **change}])).assert_partial(
        WHAT, SEARCH, run.search, f"search engines: 1 value(s) of kept engine(s) not read, the first: {what}",
    )


@pytest.mark.parametrize("engines", [
    [{}] * 400_000, [5] * 400_000, [{**USER_ENGINE, "_urls": [5] * 1_000_000}],
], ids=["engines", "numbers", "addresses"])
def test_a_small_file_does_not_give_millions_of_engines(run, engines):
    run.files(search=_search(engines))
    assert run.inventory[SEARCH][0] in ("partial", "error")
    assert len(_keys(run)) < 100_000


@pytest.mark.parametrize("last", [
    {**USER_ENGINE, "_name": "Bad", "_urls": [1] * 700_000},
    {"_name": "Bad", "_isConfigEngine": True, "_urls": [{}] * 700_000},
], ids=["added", "supplied"])
def test_an_engine_full_of_addresses_costs_no_other_engine(run, last):
    engines = [{**USER_ENGINE, "id": str(number), "_name": f"E{number}"} for number in range(5)]
    run.files(search=_search([*engines, last]))
    names = run.values("SELECT config_value FROM browser_config WHERE config_key = 'search_engine_added'")
    assert [name for name in names if name != "Bad"] == [f"E{number}" for number in range(5)]
    assert run.inventory[SEARCH][0] == "partial"


def test_nested_lists_do_not_take_gigabytes(run, monkeypatch):
    monkeypatch.setattr(firefox_parsers, "_MAX_JSON_NODES", 1_000)
    run.files(search=_search([USER_ENGINE], x=[[]] * 1_000))
    assert run.inventory[SEARCH] == ("error", "the JSON text has more than 1000 objects and lists")


def test_a_small_file_that_says_it_is_large(run):
    run.files(search=b"mozLz40\x00" + struct.pack("<I", 16 * MB + 1) + b"\x00" * 20)
    assert run.inventory[SEARCH] == ("error", f"the decompressed file would exceed the {16 * MB} byte safety limit")


def test_a_long_text_may_have_more_lists(run, monkeypatch):
    monkeypatch.setattr(firefox_parsers, "_MAX_JSON_NODES", 1_000)
    run.files(search=_search([USER_ENGINE], x=[["a text of some length"]] * 2_000))
    assert run.inventory[SEARCH] == ("ok", None)


def test_a_list_of_engines_that_is_large_itself_is_read(run):
    # A copied settings file may have 16 MB: this one has ten
    text = random.Random(0).randbytes(5 * MB).hex() + "x" * MAX_MOZLZ4_JSON_BYTES
    run.files(search=_search([USER_ENGINE], x=text))
    assert run.inventory[SEARCH] == ("ok", None)
    assert "search_engine_added" in _keys(run)


@pytest.mark.parametrize("size, limit", [
    (0, 16 * MB), (MB // 2, 16 * MB), (MB, 32 * MB), (4 * MB, 128 * MB), (16 * MB, 128 * MB), (17 * MB, 136 * MB),
])
def test_the_limit_grows_with_the_file(size, limit):
    assert firefox_parsers.decompressed_limit(size, most=128 * MB) == limit


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    run.files(f"{PAGE}x\r{FORGED}\x1b[31m;\n", _search([{**USER_ENGINE, f"x\n{FORGED}": 1, "_name": 5}]))
    assert_one_line_in_every_log(run, "search engines")
