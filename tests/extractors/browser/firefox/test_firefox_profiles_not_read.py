"""Firefox Profiles: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import json

import pytest

from extractors.browser.firefox.config import FirefoxConfigExtractor
from extractors.browser.firefox.profiles import FirefoxProfilesExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    RunLog,
    assert_one_line_in_every_log,
    not_read_run,
)
from tests.fixtures.firefox_evidence import ROAMING, FirefoxEvidence

ROOT = "/Users/alice/AppData/Roaming/Mozilla/Firefox"
FOLDER = f"{ROOT}/Profiles/a.default"
PATHS = {
    "profiles_ini": f"{ROOT}/profiles.ini", "installs_ini": f"{ROOT}/installs.ini",
    "compatibility_ini": f"{FOLDER}/compatibility.ini", "containers_json": f"{FOLDER}/containers.json",
}
TABLES = {
    "profiles_ini": "firefox_profiles", "installs_ini": "firefox_installs",
    "compatibility_ini": "firefox_profiles", "containers_json": "firefox_containers",
}
GOOD = {
    "profiles_ini": "[Profile0]\nName=a\nIsRelative=1\nPath=Profiles/a.default\n",
    "installs_ini": "[ABCD]\nDefault=Profiles/a.default\n",
    "compatibility_ini": "[Compatibility]\nLastVersion=128.0_1/2\n",
    "containers_json": json.dumps({"version": 5, "identities": [{"userContextId": 1, "name": "a"}]}),
}
WHAT = "Firefox Profiles"
INI = ["profiles_ini", "installs_ini", "compatibility_ini"]


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxProfilesExtractor())

    def files(**contents):
        entries = []
        for file_type, content in contents.items():
            path = PATHS[file_type]
            copy = run.output_dir / path.rsplit("/", 1)[1]
            copy.write_bytes(content if isinstance(content, bytes) else content.encode())
            entries.append({
                "extracted_path": copy.name, "logical_path": path, "file_type": file_type, "browser": "firefox",
            })
        run.manifest(*entries, profile_folders=[])
        return run.ingest()

    run.files = files
    return run


def _copy(run, file_type):
    return run.output_dir / PATHS[file_type].rsplit("/", 1)[1]


def _count(run, file_type) -> int:
    return run.rows(f"SELECT COUNT(*) FROM {TABLES[file_type]}")[0][0]


@pytest.mark.parametrize("file_type", GOOD)
def test_a_file_without_a_fault(run, file_type):
    run.files(**{file_type: GOOD[file_type]}).assert_success(PATHS[file_type])
    assert _count(run, file_type) == 1


@pytest.mark.parametrize("file_type", INI)
@pytest.mark.parametrize("content", [b"", b"\r\n  \n", b"\xef\xbb\xbf"], ids=["empty", "blank", "bom"])
def test_an_empty_ini_file_is_no_fault(run, file_type, content):
    run.files(**{file_type: content})
    assert run.statuses == ("success", "success") and run.log.errors == []


@pytest.mark.parametrize("file_type", INI)
@pytest.mark.parametrize("content", [b"\x00" * 200, b"no ini file\n", b"Path=x\n"], ids=["zeros", "text", "no_section"])
def test_an_ini_file_without_a_section(run, file_type, content):
    run.files(**{file_type: content}).assert_file_failed(
        PATHS[file_type], _copy(run, file_type), "the file is not empty and has no section",
    )
    assert _count(run, file_type) == 0


@pytest.mark.parametrize("file_type", INI)
def test_the_lines_firefox_ignores_are_counted(run, file_type):
    """All of them, not only those a warning names."""
    run.files(**{file_type: GOOD[file_type] + "lost\n" * 200}).assert_partial(
        WHAT, PATHS[file_type], _copy(run, file_type),
        f"lines of the file: 200 line(s) not read, the first: line {GOOD[file_type].count(chr(10)) + 1}: lost",
    )
    assert _count(run, file_type) == 1


@pytest.mark.parametrize("file_type, content", [
    ("profiles_ini", "[General]\n"), ("installs_ini", "[ABCD]\n"), ("compatibility_ini", "[Compatibility]\n"),
])
def test_a_section_without_a_key_is_no_fault(run, file_type, content):
    run.files(**{file_type: content}).assert_success(PATHS[file_type])
    # It gives no row, so a note names it
    assert run.rows("SELECT warning_type, item_name, item_value FROM extraction_warnings") == [
        ("ini_unknown_key", content.strip(), "section without a key"),
    ]


def test_what_is_behind_a_zero_byte_is_one_ignored_line(run):
    content = GOOD["profiles_ini"].encode()
    run.files(profiles_ini=content + b"\x00" * 50).assert_success(PATHS["profiles_ini"])
    run.files(profiles_ini=content + b"\x00[Profile1]\nPath=b\n")
    assert run.inventory[PATHS["profiles_ini"]][0] == "partial"
    assert "behind a zero byte" in run.inventory[PATHS["profiles_ini"]][1]


def test_a_compatibility_ini_with_another_section_only(run):
    run.files(compatibility_ini="[Other]\na=b\n").assert_file_failed(
        PATHS["compatibility_ini"], _copy(run, "compatibility_ini"), "the file has no section Compatibility",
    )
    assert _count(run, "compatibility_ini") == 0


CONTAINER = {"userContextId": 1, "name": "a"}
ONE = "containers: 1 container(s) not read, the first: "


@pytest.mark.parametrize("bad, more, reason, count", [
    (5, {}, ONE + "the entry is a number, not an object", 1),
    ({"name": "b"}, {}, ONE + "the container has no valid number (userContextId)", 1),
    ({"userContextId": 2, "name": 5}, {},
     "containers: 1 value(s) of kept container(s) not read, the first: name of container 2 is a number", 2),
    ({"userContextId": 2}, {"siteAssociations": 5},
     "sites of the containers not read: siteAssociations is a number, not an object", 2),
    ({"userContextId": 2}, {"siteAssociations": {"a.example": "x"}},
     "sites of the containers: 1 site(s) not read, the first: no valid container for a.example", 2),
    ({"userContextId": 2}, {"siteAssociations": {"a.example": {"userContextId": 1, "includeSubdomains": 1}}},
     "sites of the containers: 1 value(s) of kept site(s) not read, the first: "
     "includeSubdomains of a.example is a number, not true or false", 2),
], ids=["entry", "number", "name", "sites", "site", "subdomains"])
def test_a_container_that_cannot_be_read(run, bad, more, reason, count):
    data = json.dumps({"version": 5, "identities": [CONTAINER, bad], **more})
    run.files(containers_json=data).assert_partial(
        WHAT, PATHS["containers_json"], _copy(run, "containers_json"), reason,
    )
    assert _count(run, "containers_json") == count


def test_a_flag_that_cannot_be_used_is_not_called_false(run):
    sites = {name: {"userContextId": 1, "includeSubdomains": value} for name, value in (("a", "x"), ("b", False))}
    run.files(containers_json=json.dumps({"identities": [CONTAINER], "siteAssociations": sites}))
    [stored] = run.values("SELECT site_associations FROM firefox_containers")
    assert json.loads(stored) == [
        {"site": "a", "include_subdomains": None}, {"site": "b", "include_subdomains": False},
    ]


def test_the_last_warning_says_how_many_more(run):
    sites = {f"{number}.example": number for number in range(2, 72)}
    run.files(containers_json=json.dumps({"identities": [CONTAINER], "siteAssociations": sites}))
    texts = run.values("SELECT item_value FROM extraction_warnings")
    assert len(texts) == 51 and "20 more are not listed" in texts


def test_the_sites_of_a_container_that_is_not_there_are_named(run):
    sites = {f"{number}.example": 7 for number in range(3)}
    run.files(containers_json=json.dumps({"identities": [CONTAINER], "siteAssociations": sites}))
    [text] = run.values("SELECT item_value FROM extraction_warnings")
    assert text.startswith("3 site(s) of container 7") and text.endswith("0.example, 1.example, 2.example")


@pytest.mark.parametrize("content", [
    "", "{", "[]", "{}", '{"identities": 5}', '{"identities": [5]}', "[" * 200_000, '{"version": ' + "9" * 5000 + "}",
], ids=["empty", "broken", "list", "no_identities", "identities", "no_container", "deep", "digits"])
def test_a_containers_json_of_which_nothing_is_read(run, content):
    run.files(containers_json=content).assert_file_failed(
        PATHS["containers_json"], _copy(run, "containers_json"), "",
    )


def test_one_file_does_not_cost_the_others(run):
    run.files(**{**GOOD, "installs_ini": "lost\n"})
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert {path: status for path, (status, _) in run.inventory.items()} == {
        path: "error" if file_type == "installs_ini" else "ok" for file_type, path in PATHS.items()
    }


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    run.files(
        profiles_ini=GOOD["profiles_ini"] + f"{FORGED}\x1b[31m\r{FORGED}\n",
        containers_json=json.dumps({"identities": [CONTAINER], "siteAssociations": {f"x\n{FORGED}\x1b[31m": "x"}}),
    )
    assert_one_line_in_every_log(run, "not read")


@pytest.mark.parametrize("content, complete", [(b"", True), (b"\x00" * 200, False), (b"no ini\n", False)],
                         ids=["empty", "zeros", "text"])
def test_a_profiles_ini_without_a_section_is_unread_for_every_extractor(
    not_read_run, monkeypatch, tmp_path, content, complete,  # noqa: F811
):
    """It could name a profile in a folder that is not searched otherwise."""
    run = not_read_run(FirefoxConfigExtractor())
    evidence = FirefoxEvidence(run.evidence_db, run.case_context.evidence_id, tmp_path, monkeypatch)
    evidence.add(f"{ROAMING}/profiles.ini", content)
    evidence.add(f"{ROAMING}/Profiles/a.default/prefs.js", b'user_pref("browser.startup.page", 3);')
    run.extractor.run_extraction(evidence.fs, run.output_dir, {
        "evidence_conn": run.evidence_db, "evidence_id": run.case_context.evidence_id, "evidence_label": "x",
    }, RunLog())
    manifest = json.loads((run.output_dir / "manifest.json").read_text())
    assert manifest["status"] == ("ok" if complete else "partial")
    assert len(manifest["files"]) == 1
    notes = [note for note in manifest["notes"] if "has no section" in note]
    assert len(notes) == (0 if complete else 1)
