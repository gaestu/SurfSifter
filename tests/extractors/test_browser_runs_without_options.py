"""The browser extractors have no options: a run extracts the maximum (#162).

The Chromium and Firefox extractors (and Tor State) read only the run context
from their config: the evidence, the run id and the case paths. A run
searches every browser of the family, Browser Storage takes every store with
its fixed options.

The source scan below fails when an option is read from a run config again
(``config.get("browsers")``, ``merged_config["hash_mode"]``, ...). The
behaviour tests pass the keys of the removed Configure dialog on purpose, to
prove that they are ignored; no other test passes them (#162).

Covered elsewhere: Chromium Cache (every browser, CacheStorage, hash at
extraction whatever the config says) in
``browser/chromium/test_cache_storage_every_browser.py``, Firefox Cache in
``browser/firefox/test_cache_extractor.py``; every Firefox extractor on
every profile root in ``browser/firefox/test_profile_root_patterns.py``.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import List

import pytest

from tests.fixtures.file_list_discovery import mock_callbacks
from tests.fixtures.firefox_extractor_runs import found_profiles, run_extractor

SRC = Path(__file__).resolve().parents[2] / "src"
SCANNED = [SRC / "extractors" / "browser" / "chromium", SRC / "extractors" / "browser" / "firefox"]

# Names under which the code holds a run config
CONFIG_NAMES = {"config", "merged_config", "run_config", "widget_config", "_config", "cfg"}

# What a run config may be read for: the run context, not an option
RUN_CONTEXT_KEYS = {
    "evidence_id",
    "evidence_label",
    "evidence_conn",
    "run_id",
    # Firefox Cache opens its own connection to the evidence database
    "case_root",
    "case_db_path",
}

# Methods that read a key of a dict
READING_METHODS = {"get", "pop", "setdefault"}


def _is_config(node: ast.AST) -> bool:
    if isinstance(node, ast.Name):
        return node.id in CONFIG_NAMES
    if isinstance(node, ast.Attribute):
        return node.attr in CONFIG_NAMES
    return False


def _key(node: ast.AST):
    """The key if it is a text literal, else None."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def option_reads(source: str) -> List[str]:
    """Every read of a run config for something other than the run context,
    and every ``selected_browsers``, as "line: what" texts."""
    found = []
    for node in ast.walk(ast.parse(source)):
        key_node = None
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in READING_METHODS
            and _is_config(node.func.value)
        ):
            key_node = node.args[0] if node.args else None
        elif isinstance(node, ast.Subscript) and _is_config(node.value):
            key_node = node.slice
        elif (
            isinstance(node, ast.Compare)
            and any(isinstance(op, (ast.In, ast.NotIn)) for op in node.ops)
            and any(_is_config(comparator) for comparator in node.comparators)
        ):
            key_node = node.left
        else:
            if (
                (isinstance(node, ast.Constant) and node.value == "selected_browsers")
                or (isinstance(node, ast.Name) and node.id == "selected_browsers")
                or (isinstance(node, ast.Attribute) and node.attr == "selected_browsers")
                or (isinstance(node, (ast.arg, ast.keyword)) and node.arg == "selected_browsers")
            ):
                found.append(f"{node.lineno}: selected_browsers")
            continue
        key = _key(key_node) if key_node is not None else None
        if key not in RUN_CONTEXT_KEYS:
            found.append(f"{node.lineno}: {ast.unparse(node)}")
    return found


def _sources():
    for folder in SCANNED:
        yield from sorted(folder.rglob("*.py"))


def test_the_scan_covers_the_browser_extractors():
    names = {path.relative_to(SRC).as_posix() for path in _sources()}
    assert "extractors/browser/chromium/cache/extractor.py" in names
    assert "extractors/browser/firefox/storage/extractor.py" in names
    assert "extractors/browser/firefox/tor_state/extractor.py" in names
    assert len(names) > 60


def test_no_browser_extractor_reads_an_option_from_its_config():
    offenders = []
    for path in _sources():
        for read in option_reads(path.read_text(encoding="utf-8")):
            offenders.append(f"{path.relative_to(SRC)}:{read}")
    assert offenders == []


@pytest.mark.parametrize("source", [
    'browsers = config.get("browsers") or ALL',
    'browsers = config.get("selected_browsers", ALL)',
    'mode = merged_config.get("hash_mode", "extraction")',
    'size = config["excerpt_size"]',
    'raw = self._config.get("include_raw", False)',
    'if "include_cache_storage" in config: pass',
    'value = config.get(name)',
    'value = config.pop("worker_count", 4)',
    'def f(selected_browsers): pass',
    'f(selected_browsers=["chrome"])',
])
def test_the_scan_finds_an_option_read(source):
    """The scan is not blind: each of these fails the test above."""
    assert option_reads(source) != []


@pytest.mark.parametrize("source", [
    'evidence_id = config.get("evidence_id", 0)',
    'conn = config["evidence_conn"]',
    'mode = manifest_data.get("hash_mode", "extraction")',
    'mode = manifest.get("hash_mode")',
    'size = manifest_config.get("excerpt_size", 4096)',
    'patterns = get_patterns(browser, "cache_storage")',
])
def test_the_scan_leaves_the_run_context_and_manifests_alone(source):
    """Reading ``hash_mode`` from the manifest of the run being ingested is
    how an output of an earlier version gets its hashes."""
    assert option_reads(source) == []


# ---------------------------------------------------------------------------
# A run covers every browser of the family, whatever the config names
# ---------------------------------------------------------------------------

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
EDGE = "Users/alice/AppData/Local/Microsoft/Edge/User Data/Profile 1"
FIREFOX = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-release"
TOR = "Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default"

# The keys of the removed browser selection, naming one browser: passed to
# prove that they are ignored
ONE_CHROMIUM_BROWSER = {"browsers": ["chrome"], "selected_browsers": ["chrome"]}
ONE_FIREFOX_BROWSER = {"browsers": ["firefox"], "selected_browsers": ["firefox"]}


@pytest.mark.parametrize("name, file_name", [
    ("chromium_history", "History"),
    ("chromium_cookies", "Network/Cookies"),
])
def test_chromium_run_covers_every_browser_although_the_config_names_one(
    name, file_name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
):
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{CHROME}/{file_name}", f"{EDGE}/{file_name}"],
        extra_config=ONE_CHROMIUM_BROWSER,
    )

    assert manifest["status"] == "ok"
    assert sorted((entry["browser"], entry["profile"]) for entry in manifest["files"]) == [
        ("chrome", "Default"), ("edge", "Profile 1"),
    ]


@pytest.mark.parametrize("name, file_name", [
    ("firefox_history", "places.sqlite"),
    ("firefox_cookies", "cookies.sqlite"),
])
def test_firefox_run_covers_every_browser_although_the_config_names_one(
    name, file_name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
):
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{FIREFOX}/{file_name}", f"{TOR}/{file_name}"],
        extra_config=ONE_FIREFOX_BROWSER,
    )

    assert manifest["status"] == "ok"
    assert [(browser, path) for browser, _, path in found_profiles(manifest)] == [
        ("firefox", FIREFOX), ("tor", TOR),
    ]


# ---------------------------------------------------------------------------
# Browser Storage: fixed options
# ---------------------------------------------------------------------------


def test_chromium_browser_storage_records_its_fixed_options(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
):
    """The options of the removed dialog, all off, are passed to prove that
    they are ignored: every store of every browser, the default excerpt
    size, deleted records and images."""
    manifest = run_extractor(
        "chromium_browser_storage", extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [
            f"{CHROME}/Local Storage/leveldb/000003.log",
            f"{CHROME}/Local Storage/leveldb/CURRENT",
            f"{EDGE}/Session Storage/000003.log",
            f"{EDGE}/IndexedDB/https_example.com_0.indexeddb.leveldb/000003.log",
        ],
        extra_config={
            **ONE_CHROMIUM_BROWSER,
            "local_storage": False,
            "session_storage": False,
            "indexeddb": False,
            "excerpt_size": 16,
            "include_deleted": False,
            "extract_images": False,
        },
    )

    assert manifest["config"] == {
        "local_storage": True,
        "session_storage": True,
        "indexeddb": True,
        "excerpt_size": 4096,
        "include_deleted": True,
        "extract_images": True,
    }
    assert sorted((loc["browser"], loc["storage_type"]) for loc in manifest["storage_locations"]) == [
        ("chrome", "local_storage"), ("edge", "indexeddb"), ("edge", "session_storage"),
    ]


def test_firefox_browser_storage_records_its_fixed_options(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
):
    manifest = run_extractor(
        "firefox_browser_storage", extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{FIREFOX}/webappsstore.sqlite", f"{TOR}/storage/default/https+++a.example/ls/data.sqlite"],
        extra_config={
            **ONE_FIREFOX_BROWSER,
            "local_storage": False,
            "indexeddb": False,
            "excerpt_size": 16,
        },
    )

    assert manifest["config"] == {"local_storage": True, "indexeddb": True, "excerpt_size": 4096}
    assert sorted(loc["browser"] for loc in manifest["storage_locations"]) == ["firefox", "tor"]


def test_firefox_browser_storage_ingestion_analyses_the_values_whatever_the_config_says(
    case_context, evidence_db, tmp_path, monkeypatch,
):
    """The analysis options of the ingestion config are ignored: the URLs in
    the stored values are found (only the analysis finds them)."""
    from extractors.browser.firefox.storage.extractor import FirefoxStorageExtractor
    from tests.extractors.reingest_fixtures import FIXTURES

    output_dir = tmp_path / "firefox_browser_storage"
    output_dir.mkdir()
    FIXTURES["firefox_browser_storage"].build(output_dir, monkeypatch)

    FirefoxStorageExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {
            "evidence_label": case_context.evidence_label,
            # The options of the removed dialog, all off
            "analyze_values": False,
            "extract_urls": False,
            "extract_emails": False,
            "detect_tokens": False,
            "extract_identifiers": False,
            "excerpt_size": 16,
        },
        mock_callbacks(),
    )

    urls = {row[0] for row in evidence_db.execute("SELECT url FROM urls")}
    assert {"https://legacy.example/", "https://idb.example/"} <= urls
