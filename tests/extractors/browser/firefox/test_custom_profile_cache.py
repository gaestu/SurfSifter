"""Firefox Cache labels a cache in a folder that ``profiles.ini`` names (#6)."""
from __future__ import annotations

import pytest

from extractors.browser.firefox._profiles_ini import MAX_INI_BYTES
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache.strategies import (
    ConcurrentExtractionStrategy,
    IcatExtractionStrategy,
    SequentialExtractionStrategy,
)
from tests.extractors.browser.firefox import test_cache_partitions as partitions
from tests.extractors.browser.firefox.test_cache_deleted import (
    KEY_LIVE,
    entry_bytes,
    entry_name,
    ingest,
    manifest_entry,
    write_run,
)
from tests.extractors.browser.firefox.test_cache_partitions import (  # noqa: F401 (fixtures)
    collector,
    icat_runs,
    output_dir,
)
from tests.fixtures.firefox_evidence import FirefoxEvidence, ini_text

INI = "Users/alice/AppData/Roaming/librewolf/profiles.ini"
CUSTOM = f"Work/lw/cache2/entries/{'1' * 40}"
USUAL = f"Users/alice/AppData/Local/Mozilla/Firefox/Profiles/ab.default/cache2/entries/{'2' * 40}"
UNKNOWN = f"Work/other/cache2/entries/{'3' * 40}"


@pytest.fixture
def evidence(evidence_db, case_context, tmp_path, monkeypatch, collector):  # noqa: F811
    evidence = FirefoxEvidence(evidence_db, case_context.evidence_id, tmp_path, monkeypatch)
    evidence.add("Work/lw/prefs.js")
    for path in (CUSTOM, USUAL, UNKNOWN):
        evidence.add(path)
    return evidence


def labels(manifest) -> dict:
    return {
        entry["source_path"].lstrip("/"): (entry.get("browser"), entry.get("profile")) for entry in manifest["files"]
    }


@pytest.mark.parametrize("strategy", [SequentialExtractionStrategy, ConcurrentExtractionStrategy, IcatExtractionStrategy])
def test_cache_has_the_browser_and_profile_of_the_profiles_ini(
    evidence, strategy, output_dir, case_context, icat_runs, monkeypatch,  # noqa: F811
):
    evidence.add(INI, ini_text("D:\\Work\\lw"))
    if strategy is IcatExtractionStrategy:
        evidence.conn.execute("UPDATE file_list SET inode = id + 100")
        evidence.conn.commit()
        partitions.list_partitions(monkeypatch, [{"index": 1, "start": 2048, "block_size": 512}])
    monkeypatch.setattr(CacheFirefoxExtractor, "_select_strategy", lambda *args, **kwargs: strategy())
    _ok, manifest, _callbacks = partitions.run(evidence.fs, output_dir, case_context)
    found = labels(manifest)
    assert found[CUSTOM] == ("librewolf", "lw")
    assert found[USUAL][1] == "ab.default"
    assert found[UNKNOWN][0] in (None, "firefox")


def test_unreadable_profiles_ini_is_a_note_and_the_run_stays_ok(
    evidence, output_dir, case_context, monkeypatch,  # noqa: F811
):
    evidence.add(INI, b"x" * (MAX_INI_BYTES + 1))
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy", lambda *args, **kwargs: SequentialExtractionStrategy())
    _ok, manifest, _callbacks = partitions.run(evidence.fs, output_dir, case_context)
    assert manifest["status"] == "ok"
    assert len(manifest["files"]) == 3
    [note] = manifest["notes"]
    assert INI in note and "may be missing" in note


def test_rows_have_the_browser_of_the_manifest(tmp_path, case_context, evidence_db):
    entry = manifest_entry(f"Work/lw/cache2/entries/{entry_name(KEY_LIVE)}")
    entry.update(browser="librewolf", profile="lw")
    write_run(tmp_path, [(entry, entry_bytes(KEY_LIVE))])
    ingest(tmp_path, evidence_db, case_context)
    rows = evidence_db.execute(
        "SELECT DISTINCT browser, profile FROM browser_cache_inventory WHERE artifact_type = 'cache_firefox'"
    ).fetchall()
    assert [tuple(row) for row in rows] == [("librewolf", "lw")]


def test_stream_that_is_copied_after_its_file_has_the_same_labels(
    evidence, output_dir, case_context, monkeypatch,  # noqa: F811
):
    """The file has the stream of a compressed file but is not decompressed,
    so its stream is copied as well (#254)."""
    evidence.add(INI, ini_text("D:\\Work\\lw"))
    evidence.add(f"{CUSTOM}:WofCompressedData")
    monkeypatch.setattr(
        CacheFirefoxExtractor, "_select_strategy", lambda *args, **kwargs: SequentialExtractionStrategy())
    _ok, manifest, _callbacks = partitions.run(evidence.fs, output_dir, case_context)
    assert labels(manifest)[f"{CUSTOM}:WofCompressedData"] == ("librewolf", "lw")
