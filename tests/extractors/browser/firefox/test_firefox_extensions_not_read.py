"""Firefox Extensions: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import json

import pytest

from extractors.browser.firefox.extensions import FirefoxExtensionsExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    assert_tags_stay,
    not_read_run,
)

FOLDER = "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/a.default"
EXTENSIONS = f"{FOLDER}/extensions.json"
ADDONS = f"{FOLDER}/addons.json"
WHAT = "Firefox Extensions"
ONE = "add-ons: 1 record(s) not read, the first: "
VALUE = "add-ons: 1 value(s) of kept record(s) not read, the first: "
LISTING = {"id": "a@x", "amoListingURL": "https://addons.mozilla.org/a"}


def addon(addon_id: str = "a@x", **more) -> dict:
    return {
        "id": addon_id, "type": "extension", "version": "1.0", "active": True,
        "defaultLocale": {"name": "A", "creator": None}, **more,
    }


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxExtensionsExtractor())
    run.extensions, run.addons = run.output_dir / "extensions.json", run.output_dir / "addons.json"

    def files(extensions=None, addons=None):
        entries = []
        for copy, path, data in ((run.extensions, EXTENSIONS, extensions), (run.addons, ADDONS, addons)):
            if data is not None:
                copy.write_text(data if isinstance(data, str) else json.dumps(data))
                entries.append({
                    "extracted_path": copy.name, "logical_path": path, "filename": copy.name, "browser": "firefox",
                })
        run.manifest(*entries, extractor="firefox_extensions", xpi_files=[])
        return run.ingest()

    run.files = files
    return run


def _ids(run) -> list:
    return run.values("SELECT extension_id FROM browser_extensions")


@pytest.mark.parametrize("extensions, addons, ids", [
    ({"addons": [addon(), addon("b@x")]}, {"addons": [LISTING]}, ["a@x", "b@x"]),
    ({"addons": []}, {"addons": []}, []),
    # Types that are left out by design, also without an id
    ({"addons": [addon(type="locale"), {"type": "dictionary"}, addon("b@x")]}, None, ["b@x"]),
    # The preferences and links of the add-on were never there
    ({"addons": [addon(new=1)], "new": 1}, {"addons": [{**LISTING, "amoListingURL": None, "new": 1}]}, ["a@x"]),
], ids=["usual", "empty", "types", "unknown_keys"])
def test_files_without_a_fault(run, extensions, addons, ids):
    run.files(extensions, addons).assert_success(EXTENSIONS, *([ADDONS] if addons else []))
    assert _ids(run) == ids


@pytest.mark.parametrize("bad, reason, ids", [
    (5, ONE + "the entry is a number, not an object", ["a@x"]),
    ({"type": "extension"}, ONE + "the add-on has no id", ["a@x"]),
    ({"type": "extension", "id": 5}, ONE + "id is a number, not a text", ["a@x"]),
    (addon("b@x", version=5), VALUE + "TypeError: version is a number, not a text", ["a@x", "b@x"]),
    (addon("b@x", installDate="x"), VALUE + "TypeError: installDate is a text, not a number", ["a@x", "b@x"]),
    (addon("b@x", active="x"), VALUE + "TypeError: active is a text, not true or false", ["a@x", "b@x"]),
    (addon("b@x", defaultLocale=5), VALUE + "defaultLocale is a number, not an object", ["a@x", "b@x"]),
], ids=["entry", "id", "id_type", "version", "time", "active", "locale"])
def test_an_add_on_that_cannot_be_read(run, bad, reason, ids):
    run.files({"addons": [addon(), bad]}).assert_partial(WHAT, EXTENSIONS, run.extensions, reason)
    assert _ids(run) == ids


@pytest.mark.parametrize("data, note", [
    ({}, "the file has no list of add-ons (addons)"),
    ({"addons": {}}, "addons is an object, not a list"),
    ({"addons": [{"type": "extension"}]}, ONE + "the add-on has no id"),
    ("[]", "the content of the file is a list, not an object"),
    ("{", ""), ("", ""), ("[" * 200_000, ""), ('{"addons": ' + "9" * 5000 + "}", ""),
], ids=["no_addons", "addons", "no_id", "list", "broken", "empty", "deep", "digits"])
def test_a_file_of_which_nothing_is_read(run, data, note):
    run.files(data).assert_file_failed(EXTENSIONS, run.extensions, note)
    assert _ids(run) == []


@pytest.mark.parametrize("data", [{}, "{", {"addons": 5}], ids=["no_addons", "broken", "addons"])
def test_an_addons_json_does_not_cost_the_extensions(run, data):
    run.files({"addons": [addon()]}, data)
    assert run.inventory[EXTENSIONS] == ("ok", None) and run.inventory[ADDONS][0] == "error"
    [error] = run.log.errors
    assert ADDONS in error and run.addons.name in error
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert _ids(run) == ["a@x"]


def test_the_readable_entries_of_an_addons_json_are_used(run):
    run.files({"addons": [addon()]}, {"addons": [5, LISTING]})
    assert run.inventory[ADDONS] == ("partial", ONE + "the entry is a number, not an object")
    assert run.values("SELECT homepage_url FROM browser_extensions") == [LISTING["amoListingURL"]]


def test_a_flag_that_cannot_be_used_is_not_called_disabled(run):
    run.files({"addons": [addon(active="x", version=5)]})
    assert run.rows("SELECT enabled, version FROM browser_extensions") == [(None, None)]
    assert_tags_stay(run, "browser_extension", "browser_extensions", "enabled = 1, version = '5'")


def test_tags_stay_when_the_type_of_a_value_was_wrong(run):
    run.files({"addons": [addon(signedState="0", installDate=True, updateDate=True, defaultLocale={"creator": 5})]})
    assert_tags_stay(
        run, "browser_extension", "browser_extensions",
        "risk_factors = NULL, install_time = '1970-01-01T00:00:00.001000+00:00', update_time = install_time",
    )


def test_a_long_id_is_not_copied_into_every_warning(run):
    run.files({"addons": [addon("i" * 5_000, **{f"k{number}": 1 for number in range(50)})]})
    lengths = run.values("SELECT LENGTH(item_name) FROM extraction_warnings")
    assert len(lengths) == 50 and lengths[-1] < 300


def test_texts_and_keys_sqlite_cannot_store(run):
    data = addon("a\ud800", defaultLocale={"name": "\udfff"}, **{"k\ud800": 1})
    run.files({"addons": [data], "k\ud800": 1}).assert_success(EXTENSIONS)
    assert run.rows("SELECT extension_id, name FROM browser_extensions") == [("a\\ud800", "\\udfff")]


def test_a_small_file_does_not_give_millions_of_records(run):
    run.files({"addons": [{"id": str(number)} for number in range(100_000)]})
    status, note = run.inventory[EXTENSIONS]
    assert status == "partial" and "record(s) not read, the first: ValueError: " in note


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    text = f"x\n{FORGED}\x1b[31m"
    run.files({"addons": [addon(text, defaultLocale={"name": text}, version=5), addon(f"b{text}")]})
    assert_one_line_in_every_log(run, "add-ons")
