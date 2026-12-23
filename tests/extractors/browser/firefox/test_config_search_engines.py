"""The search engines of a Firefox profile in Browser Config (#8)."""

from __future__ import annotations

import json
import struct

import pytest

from core.database.helpers.browser_config import get_browser_configs
from extractors._shared.unread_parts import UnreadParts
from extractors.browser.firefox.config import FirefoxConfigExtractor, parse_firefox_pref_file, parse_search_engines
from extractors.browser.firefox._parsers import MAX_MOZLZ4_JSON_BYTES
from extractors.browser.firefox.config._search_engines import verification_hash
from tests.fixtures.file_list_discovery import mock_callbacks
from tests.fixtures.files_not_read import mozlz4
from tests.fixtures.firefox_evidence import ROAMING, FirefoxEvidence

FOLDER = "abc.default-release"
PATH = f"{ROAMING}/Profiles/{FOLDER}/search.json.mozlz4"

GOOGLE = {"id": "google", "_name": "Google", "_isConfigEngine": True, "_metaData": {"order": 1}}
DDG = {"id": "ddg", "_name": "DuckDuckGo", "_isConfigEngine": True, "_metaData": {"order": 3}}
# Written by Firefox 159 for an engine added in its settings, in a profile
# folder of the name FOLDER, with the hash it wrote when it became the default
CASE_ID = "db13e319-6b3f-4f84-9111-63cdc5eb85cb"
CASE_HASH = "qOYf0b+DZpz0UQ1fV3R/2hqHAnXXBls/Ig58rb9+KYo="
CASE = {
    "id": CASE_ID,
    "_name": "Case Search",
    "_loadPath": "[user]",
    "_metaData": {"alias": "cs", "order": 6, "loadPathHash": "cfeNdBcwWOk3P1o+gx1idaYAIP8NhiojqkoCrftCR48="},
    "_urls": [{"params": [], "rels": [], "template": "https://search.example/find?q={searchTerms}"}],
    "_definedAliases": [],
}
OWN_DEFAULT = "no engine other than the browser's own default is set"
ADDED_BY_USER = "added by the user, or by Firefox in place of an engine it no longer offers"
WRONG_HASH = "its verification hash does not match"


def search_json(engines, meta=None, version=14) -> bytes:
    return mozlz4({"version": version, "engines": engines, "metaData": meta or {}})


def unread_parts() -> UnreadParts:
    return UnreadParts("Firefox Browser Config", PATH, "copy")


def parse(content: bytes, browser: str = "firefox", path: str = PATH, unread=None):
    return [
        (row["config_key"], row["config_value"], row["notes"])
        for row in parse_search_engines(
            content, browser=browser, profile=FOLDER, source_path=path, run_id="r", config_type="search_json",
            unread=unread_parts() if unread is None else unread,
        )
    ]


def added(engine: dict, version: int = 14):
    """The rows of an engine as an added one."""
    return [row[1:] for row in parse(search_json([engine], version=version)) if row[0] == "search_engine_added"]


# ------------------------------------------------------------------ the default
def test_new_profile_has_the_default_of_the_browser():
    assert parse(search_json([GOOGLE, DDG], {"appDefaultEngineId": "google", "useSavedOrder": False})) == [
        ("search_default_engine", "Google", OWN_DEFAULT),
    ]


def test_engine_of_the_browser_as_default():
    # Firefox does not check the hash of its own engines
    meta = {"appDefaultEngineId": "google", "defaultEngineId": "ddg", "defaultEngineIdHash": "wrong"}
    assert parse(search_json([GOOGLE, DDG], meta)) == [
        ("search_default_engine", "DuckDuckGo", "an engine that comes with the browser"),
    ]


def test_added_engine_as_default():
    meta = {"appDefaultEngineId": "google", "defaultEngineId": CASE_ID, "defaultEngineIdHash": CASE_HASH}
    assert parse(search_json([GOOGLE, CASE], meta)) == [
        ("search_default_engine", "Case Search", "an added engine, see search_engine_added"),
        ("search_engine_added", "Case Search",
         'search_url="https://search.example/find?q={searchTerms}"; ' + ADDED_BY_USER + '; keyword="cs"; '
         'load_path="[user]"'),
    ]


def test_hash_is_the_one_firefox_writes():
    assert verification_hash(FOLDER, CASE_ID) == CASE_HASH


@pytest.mark.parametrize("browser, path, stored, wrong", [
    ("firefox", PATH, CASE_HASH, False),
    ("firefox", PATH.replace("/", "\\"), CASE_HASH, False),
    ("firefox", PATH, "changed", True),
    ("firefox_esr", PATH, None, True),
    ("firefox", PATH.replace(FOLDER, "copy"), CASE_HASH, True),
    # The hash has the name of the application in it: nothing is said for a fork
    ("librewolf", PATH, "changed", False),
])
def test_default_with_a_wrong_hash_is_noted(browser, path, stored, wrong):
    meta = {"defaultEngineId": CASE_ID, "defaultEngineIdHash": stored}
    key, value, note = parse(search_json([CASE], meta), browser, path)[0]
    assert (key, value) == ("search_default_engine", "Case Search")
    assert (WRONG_HASH in note) is wrong


def test_offered_engine_the_user_installed_needs_no_hash():
    # Firefox writes the private default without a hash when it fills it in
    ecosia = {"id": "ecosia", "_name": "Ecosia", "_isConfigEngine": True, "_metaData": {"user-installed": True}}
    rows = parse(search_json([ecosia], {"defaultEngineId": "ecosia", "privateDefaultEngineId": "ecosia"}))
    assert [row[:2] for row in rows] == [
        ("search_default_engine", "Ecosia"),
        ("search_default_engine_private", "Ecosia"),
        ("search_engine_added", "Ecosia"),
    ]
    assert not any(WRONG_HASH in row[2] for row in rows)


@pytest.mark.parametrize("version, value", [(1, "Yandex"), (4, "Yandex"), (5, None), (6, None), (14, None), (None, None)])
def test_search_default_of_an_old_firefox_is_not_used_in_a_newer_file(version, value):
    key, found, note = parse(search_json([GOOGLE], {"current": "", "searchDefault": "Yandex"}, version))[0]
    assert (key, found) == ("search_default_engine", value)
    assert note.startswith(OWN_DEFAULT)
    assert ("does not name" in note) is (value is None)


@pytest.mark.parametrize("version", [1, 6])
def test_old_file_names_the_default(version):
    # An old Firefox in a profile of a newer one: the ids stay in the file and are not used
    meta = {"current": "Case Search", "hash": verification_hash(FOLDER, "Case Search"), "defaultEngineId": "ddg"}
    assert parse(search_json([DDG, CASE], meta, version))[0] == (
        "search_default_engine", "Case Search", "an added engine, see search_engine_added",
    )


def test_newer_file_does_not_use_the_old_names():
    meta = {"current": "Case Search", "defaultEngineId": "", "appDefaultEngineId": "google"}
    assert parse(search_json([GOOGLE, CASE], meta, 7))[0] == ("search_default_engine", "Google", OWN_DEFAULT)


@pytest.mark.parametrize("version", [None, "14", True])
def test_file_without_a_usable_version(version):
    assert parse(search_json([DDG], {"defaultEngineId": "ddg"}, version))[0][1] == "DuckDuckGo"
    assert parse(search_json([DDG], {"current": "DuckDuckGo"}, version))[0][1] == "DuckDuckGo"


def test_own_default_that_the_file_does_not_name():
    assert parse(search_json([GOOGLE])) == [
        ("search_default_engine", None, f"{OWN_DEFAULT}; the file does not name the browser's own default"),
    ]


def test_default_that_is_not_in_the_file():
    assert parse(search_json([GOOGLE], {"defaultEngineId": "gone"})) == [
        ("search_default_engine", "gone", "the file has no engine with this name or id"),
    ]


@pytest.mark.parametrize("version, key, value", [(14, "privateDefaultEngineId", "ddg"), (6, "private", "DuckDuckGo")])
def test_default_for_private_windows(version, key, value):
    rows = parse(search_json([GOOGLE, DDG], {key: value}, version))
    assert [row[:2] for row in rows] == [
        ("search_default_engine", None), ("search_default_engine_private", "DuckDuckGo"),
    ]
    assert rows[1][2].startswith("used only while a separate engine for private windows is switched on")


@pytest.mark.parametrize("name", ["separatePrivateDefault", "separatePrivateDefault.enabled"])
def test_switch_for_the_private_default_is_read_from_prefs(name):
    records = parse_firefox_pref_file(
        f'user_pref("browser.search.{name}", true);',
        browser="firefox", profile=FOLDER, source_path="prefs.js", run_id="r", config_type="prefs_js",
    )
    assert [(row["config_key"], row["config_value"]) for row in records] == [("search_separate_private_default", "true")]


# ------------------------------------------------------------ the added engines
@pytest.mark.parametrize("engine", [
    {"_isConfigEngine": True},
    {"_isAppProvided": True},
    {"_isBuiltin": True, "extensionID": "google@search.mozilla.org", "_loadPath": "[other]addEngineWithDetails:x"},
    {"_loadPath": "[app]/google.xml"},
    {"_loadPath": "jar:[app]/omni.ja!browser/google.xml"},
    {"_loadPath": "[distribution]/searchplugins/common/x.xml"},
    {"_loadPath": "jar:[profile]/extensions/langpack-de@firefox.mozilla.org.xpi!browser/x.xml"},
    {"_loadPath": "[other]addEngineWithDetails:ddg@search.mozilla.org", "extensionID": "ddg@search.mozilla.org"},
])
def test_engine_of_the_browser_is_not_an_added_one(engine):
    assert added({"_name": "X", **engine}) == []


@pytest.mark.parametrize("engine, origin", [
    ({"_loadPath": "[user]"}, ADDED_BY_USER.removeprefix("added by ")),
    ({"_loadPath": "[other]addEngineWithDetails:set-via-user"}, "the user"),
    ({"_isConfigEngine": True, "_metaData": {"user-installed": True}}, "the user, from the engines the browser offers"),
    ({"_loadPath": "[policy]"}, "an enterprise policy"),
    ({"_loadPath": "[other]addEngineWithDetails:set-via-policy", "_extensionID": "set-via-policy"},
     "an enterprise policy"),
    ({"_loadPath": "[https]b.example/x.xml:set-via-policy"}, "an enterprise policy"),
    # A website chooses the name of its engine
    ({"_loadPath": "[https]b.example/set-via-policy.xml"}, 'the search description of the website "b.example"'),
    ({"_loadPath": "[https]b.example/set-via-user.xml"}, 'the search description of the website "b.example"'),
    ({"_loadPath": "[addon]a@b.example", "_extensionID": "a@b.example"}, 'the add-on "a@b.example"'),
    ({"_loadPath": "[https]b.example/x.xml:a@b.example", "extensionID": "a@b.example"}, 'the add-on "a@b.example"'),
    ({"_loadPath": "jar:[profile]/extensions/a@b.example.xpi!/x.xml"}, "an add-on"),
    ({"_loadPath": "[other]addEngineWithDetails"}, "an add-on"),
    ({"_loadPath": "[https]shop.example/shop.xml"}, 'the search description of the website "shop.example"'),
    ({"_loadPath": "[profile]/searchplugins/x.xml"}, "not known"),
    ({"_loadPath": None}, "not known"),
    ({}, "not known"),
])
def test_origin_of_an_added_engine(engine, origin):
    ((name, note),) = added({"_name": "X", **engine})
    assert name == "X"
    assert f"added by {origin}" in note.split("; load_path=")[0].split("; ")


@pytest.mark.parametrize("urls, expected", [
    # The parameters of a POST are shown too
    ([{"template": "https://a.example/s", "method": "POST",
       "params": [{"name": "q", "value": "{searchTerms}"}, {"name": "src", "value": "ff"}]}],
     'search_url="https://a.example/s?q={searchTerms}&src=ff"; method="POST"; '),
    ([{"template": "https://a.example/s?x=1", "params": [{"name": "q", "value": "{searchTerms}"}, {"name": "n"}, 5]}],
     'search_url="https://a.example/s?x=1&q={searchTerms}"; '),
    # Not the address of the suggestions
    ([{"type": "application/x-suggestions+json", "template": "https://a.example/suggest"},
      {"type": "text/html", "template": "https://a.example/s"}],
     'search_url="https://a.example/s"; '),
    ([5, {"template": None}], ""),
    ("none", ""),
])
def test_search_address(urls, expected):
    ((_, note),) = added({"_name": "X", "_loadPath": "[user]", "_urls": urls})
    assert note == expected + ADDED_BY_USER + '; load_path="[user]"'


def test_policy_engine_the_user_removed_is_marked():
    ((_, note),) = added({"_name": "X", "_loadPath": "[policy]", "_metaData": {"hidden": True}})
    assert note == 'added by an enterprise policy; removed or hidden in the browser; load_path="[policy]"'


def test_text_of_the_file_cannot_pass_for_another_part_of_the_note():
    ((_, note),) = added({"_name": "X", "_loadPath": "[addon]", "_metaData": {"alias": 'x"; added by the user'}})
    assert note == 'added by an add-on; keyword="x\\"; added by the user"; load_path="[addon]"'


# ----------------------------------------------------- files that cannot be read
@pytest.mark.parametrize("content", [
    b"",
    b"mozLz40\x00",
    b"no lz4 file at all",
    b"mozLz40\x00" + struct.pack("<I", 100) + b"\xff\xff\xff",
    b"mozLz40\x00" + struct.pack("<I", MAX_MOZLZ4_JSON_BYTES + 1) + b"\x00",
    mozlz4(b"{no json"),
    mozlz4(b"[" * 200_000),
    mozlz4([]),
    mozlz4({"version": 14, "metaData": {}}),
])
def test_file_that_is_no_list_of_engines(content):
    with pytest.raises(ValueError):
        parse(content)


def test_values_of_a_wrong_type():
    engines = [5, None, {"_name": 7, "_metaData": [], "_urls": {}, "_loadPath": 3}]
    unread = unread_parts()
    # metaData names the default engine: without it there is no statement about it
    assert parse(mozlz4({"version": 14, "engines": engines, "metaData": [1]}), unread=unread) == [
        ("search_engine_added", None, "added by not known"),
    ]
    assert unread.note == "; ".join([
        "default engine not read: metaData is a list, not an object",
        "default engine of private windows not read: metaData is a list, not an object",
        "search engines: 2 engine(s) not read, the first: the engine is a number, not an object",
        "search engines: 4 value(s) of kept engine(s) not read, the first: _name is a number, not a text",
    ])


# ------------------------------------------------------------------ in a run
@pytest.fixture
def run(evidence_db, case_context, tmp_path, monkeypatch):
    evidence = FirefoxEvidence(evidence_db, case_context.evidence_id, tmp_path, monkeypatch)
    out = tmp_path / "output"
    extractor = FirefoxConfigExtractor()

    def _run():
        config = {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id, "evidence_label": "x"}
        callbacks = mock_callbacks()
        assert extractor.run_extraction(evidence.fs, out, config, callbacks)
        result = extractor.run_ingestion(out, evidence_db, case_context.evidence_id, config, callbacks)
        return result, json.loads((out / "manifest.json").read_text()), callbacks

    evidence.run = _run
    evidence.out = out
    return evidence


def test_run_over_all_partitions(run):
    linux = "home/bob/.mozilla/firefox/xyz.default/search.json.mozlz4"
    run.add(PATH, search_json([GOOGLE, CASE], {"defaultEngineId": CASE_ID, "defaultEngineIdHash": CASE_HASH}))
    run.add(PATH.replace("search.json.mozlz4", "prefs.js"), b'user_pref("browser.startup.page", 3);')
    run.add(linux, search_json([GOOGLE, DDG], {"appDefaultEngineId": "ddg"}), partition=2)
    run.add("Users/alice/Downloads/search.json.mozlz4", search_json([CASE]))

    result, manifest, callbacks = run.run()

    assert result.counts["config_records"] == 4
    callbacks.on_error.assert_not_called()
    copies = {item["logical_path"]: item["extracted_path"] for item in manifest["files"]}
    assert set(copies) == {f"/{PATH}", f"/{PATH.replace('search.json.mozlz4', 'prefs.js')}", f"/{linux}"}
    assert copies[f"/{linux}"].endswith("_search_json.mozlz4")
    rows = get_browser_configs(run.conn, run.evidence_id, config_type="search_json")
    assert [
        (row["partition_index"], row["profile"], row["source_path"], row["config_key"], row["config_value"])
        for row in rows
    ] == [
        (1, FOLDER, f"/{PATH}", "search_default_engine", "Case Search"),
        (1, FOLDER, f"/{PATH}", "search_engine_added", "Case Search"),
        (2, "xyz.default", f"/{linux}", "search_default_engine", "DuckDuckGo"),
    ]
    assert rows[0]["forensic_path"] == f"p1:/{PATH}"
    assert WRONG_HASH not in rows[0]["notes"]


def test_user_js_note_is_not_put_on_a_search_engine(run):
    run.add(PATH, search_json([GOOGLE], {"appDefaultEngineId": "google"}))
    for name in ("prefs.js", "user.js"):
        run.add(PATH.replace("search.json.mozlz4", name), b'user_pref("browser.search.defaultenginename", "Bing");')
    run.run()
    rows = get_browser_configs(run.conn, run.evidence_id, config_key="search_default_engine")
    assert {row["config_type"]: "user.js may override" in row["notes"] for row in rows} == {
        "prefs_js": True, "user_js": True, "search_json": False,
    }


def test_damaged_file_is_reported_and_the_others_are_read(run):
    run.add(PATH, b"mozLz40\x00damaged")
    run.add(PATH.replace("search.json.mozlz4", "prefs.js"), b'user_pref("browser.startup.page", 3);')

    result, _, callbacks = run.run()

    assert result.counts["config_records"] == 1
    callbacks.on_error.assert_called_once()
    assert [tuple(row) for row in run.conn.execute(
        "SELECT warning_type, artifact_type, source_file FROM extraction_warnings"
    )] == [("file_corrupt", "search_json", f"/{PATH}")]
    assert sorted(tuple(row) for row in run.conn.execute(
        "SELECT ingestion_status, logical_path FROM browser_cache_inventory"
    )) == [("error", f"/{PATH}"), ("ok", f"/{PATH.replace('search.json.mozlz4', 'prefs.js')}")]


def test_name_that_sqlite_cannot_store(run):
    text = b'{"version": 14, "metaData": {}, "engines": [{"_name": "a\\ud800b", "_loadPath": "[user]\\udfff"}]}'
    run.add(PATH, mozlz4(text))
    result, _, _ = run.run()
    assert result.counts["config_records"] == 2
    rows = get_browser_configs(run.conn, run.evidence_id, config_key="search_engine_added")
    assert rows[0]["config_value"] == "a?b"
