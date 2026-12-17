"""macOS Plist Reader: plist files of every partition (issue #93).

The extractor searched only the open partition. It now finds the plist files
through the file list on every partition, copies each one to
``plists/p{partition}/<path>`` and records the partition in the manifest, in
``extracted_files`` and in every ``os_indicators`` row. Two directories stand
for partitions 1 and 2 of an EWF image; partition 1 is the open one.
"""
from __future__ import annotations

import hashlib
import json
import plistlib
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output
from extractors.system.macos_plist.extractor import plist_output_path
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

NAME = "system_macos_plist"

SYSTEM_VERSION = "/System/Library/CoreServices/SystemVersion.plist"
FINDER = "/Users/alice/Library/Preferences/com.apple.finder.plist"
QUARANTINE = "/Users/alice/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2"
# Not at the root of the partition
BACKUP = "/Volumes/Backup/System/Library/CoreServices/SystemVersion.plist"

VERSIONS = {1: "14.1", 2: "13.6"}


def system_version(partition: int) -> bytes:
    fmt = plistlib.FMT_XML if partition == 1 else plistlib.FMT_BINARY
    return plistlib.dumps(
        {"ProductName": "macOS", "ProductVersion": VERSIONS[partition], "ProductBuildVersion": f"B{partition}"},
        fmt=fmt,
    )


def finder(partition: int) -> bytes:
    return plistlib.dumps({"FXRecentFolders": [{"name": f"Folder of partition {partition}"}]})


def quarantine_db(tmp_path: Path, partition: int) -> bytes:
    """A QuarantineEventsV2 database with one event."""
    db_path = tmp_path / f"quarantine{partition}.sqlite"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE LSQuarantineEvent (LSQuarantineEventIdentifier TEXT, LSQuarantineTimeStamp REAL, "
        "LSQuarantineAgentBundleIdentifier TEXT, LSQuarantineAgentName TEXT, "
        "LSQuarantineDataURLString TEXT, LSQuarantineOriginURLString TEXT, "
        "LSQuarantineSenderName TEXT, LSQuarantineSenderAddress TEXT, LSQuarantineTypeNumber INTEGER)"
    )
    conn.execute(
        "INSERT INTO LSQuarantineEvent VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (f"event-{partition}", 727012800.0, "com.apple.Safari", "Safari",
         f"https://partition{partition}.example/file.zip", "https://example.com/download", None, None, 0),
    )
    conn.commit()
    conn.close()
    return db_path.read_bytes()


def put(root: Path, path: str, content: bytes) -> None:
    write_file(root, path.lstrip("/"), content)


def changed(name: str, original: str) -> str:
    """A path part that was changed: ``~`` and eight hex characters of the hash of the original."""
    return f"{name}~{hashlib.sha256(original.encode()).hexdigest()[:8]}"


def cancel_after(calls: int) -> Mock:
    """is_cancelled() that answers True from call ``calls + 1`` on."""
    counter = {"n": 0}

    def is_cancelled():
        counter["n"] += 1
        return counter["n"] > calls

    return Mock(side_effect=is_cancelled)


def read_manifest(output_dir: Path) -> dict:
    return json.loads((output_dir / "manifest.json").read_text())


def finish_status(collector) -> str:
    """Status the statistics run was last finished with."""
    call = collector.finish_run.call_args
    return call.kwargs["status"] if "status" in call.kwargs else call.args[2]


def quarantine_companions(path: str) -> list[str]:
    """QuarantineEventsV2 is SQLite: its journal files are read by their path beside it (#151)."""
    return [path + suffix for suffix in ("-wal", "-journal", "-shm")]


def files_below(folder: Path) -> list[str]:
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file())


def indicator_rows(conn):
    return [
        tuple(row) for row in conn.execute(
            "SELECT partition_index, type, value, hive FROM os_indicators "
            "WHERE provenance = 'macos_plist' ORDER BY COALESCE(partition_index, -1), type, value"
        )
    ]


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def evidence_id(case_context):
    return case_context.evidence_id


@pytest.fixture
def config(case_context, evidence_db):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


@pytest.fixture
def extractor(extractor_registry):
    return extractor_registry.get(NAME)


@pytest.fixture
def roots(tmp_path):
    return make_partition_roots(tmp_path)


@pytest.fixture
def opened(monkeypatch, roots):
    return patch_open_ewf_partition(monkeypatch, roots)


@pytest.fixture
def open_fs(roots):
    return PartitionFS(roots[1], 1, EWF_PATHS)


@pytest.fixture
def output_dir(tmp_path):
    return tmp_path / "case" / "evidences" / "EVID" / "macos_plist"


@pytest.fixture
def contents(tmp_path):
    """Content of every plist: (partition, path) -> bytes."""
    result = {}
    for index in (1, 2):
        result[(index, SYSTEM_VERSION)] = system_version(index)
        result[(index, FINDER)] = finder(index)
        result[(index, QUARANTINE)] = quarantine_db(tmp_path, index)
        result[(index, BACKUP)] = system_version(index)
    return result


@pytest.fixture
def two_systems(roots, contents, evidence_db, evidence_id):
    """Both partitions have the same plist paths with their own content.

    The quarantine database is on both partitions, but the file list gives it
    for partition 2 only.
    """
    for (index, path), content in contents.items():
        put(roots[index], path, content)
    inode = 50
    for index in (1, 2):
        for path in (SYSTEM_VERSION, FINDER, BACKUP):
            inode += 1
            add_to_file_list(evidence_db, evidence_id, path, index, inode=str(inode))
    add_to_file_list(evidence_db, evidence_id, QUARANTINE, 2, inode="99")
    add_to_file_list(evidence_db, evidence_id, "/Users/alice/Library/Preferences/com.apple.dock.plist", 1)
    return [(1, SYSTEM_VERSION), (1, FINDER), (2, SYSTEM_VERSION), (2, FINDER), (2, QUARANTINE)]


# ---------------------------------------------------------------------------
# Where a copy goes
# ---------------------------------------------------------------------------

class TestPlistOutputPath:
    def test_partition_folder_and_evidence_path(self):
        assert plist_output_path(SYSTEM_VERSION, 2) == "p2/System/Library/CoreServices/SystemVersion.plist"

    def test_path_without_a_leading_slash(self):
        assert plist_output_path(SYSTEM_VERSION.lstrip("/"), 1) == plist_output_path(SYSTEM_VERSION, 1)

    def test_same_path_on_two_partitions(self):
        assert plist_output_path(FINDER, 1) != plist_output_path(FINDER, 2)
        assert plist_output_path(FINDER, 0).startswith("p0/")

    def test_two_users(self):
        other = FINDER.replace("alice", "bob")

        assert plist_output_path(FINDER, 1) != plist_output_path(other, 1)

    def test_backslashes_are_separators(self):
        assert plist_output_path("Users\\alice\\x.plist", 1) == "p1/Users/alice/x.plist"

    @pytest.mark.parametrize("path, expected", [
        ("/Users/../../etc/passwd.plist", f"p1/Users/{changed('_', '..')}/{changed('_', '..')}/etc/passwd.plist"),
        ("../../outside.plist", f"p1/{changed('_', '..')}/{changed('_', '..')}/outside.plist"),
        ("/Users/./x.plist", f"p1/Users/{changed('_', '.')}/x.plist"),
        ("..\\..\\outside.plist", f"p1/{changed('_', '..')}/{changed('_', '..')}/outside.plist"),
        ("/Users/a:b/x.plist", f"p1/Users/{changed('a_b', 'a:b')}/x.plist"),
        ("/Users/a\x00b/x\n.plist",
         f"p1/Users/{changed('a_b', 'a' + chr(0) + 'b')}/{changed('x_.plist', 'x' + chr(10) + '.plist')}"),
        ("/Users/NUL/con.plist", f"p1/Users/{changed('_NUL', 'NUL')}/{changed('_con.plist', 'con.plist')}"),
    ])
    def test_part_that_is_not_a_plain_name(self, path, expected):
        assert plist_output_path(path, 1) == expected

    @pytest.mark.parametrize("first, second", [
        ("/Users/a:b/Library/Preferences/com.apple.finder.plist",
         "/Users/a_b/Library/Preferences/com.apple.finder.plist"),
        ("/Users/a?b/x.plist", "/Users/a*b/x.plist"),
        ("/Users/alice./x.plist", "/Users/alice/x.plist"),
        ("/Applications/" + "x" * 300 + "/Contents/Info.plist",
         "/Applications/" + "x" * 301 + "/Contents/Info.plist"),
    ])
    def test_two_paths_of_the_evidence_get_two_output_paths(self, first, second):
        """A part that had to be changed carries a hash of its original name."""
        assert plist_output_path(first, 1) != plist_output_path(second, 1)
        assert plist_output_path(first, 1).casefold() != plist_output_path(second, 1).casefold()

    @pytest.mark.parametrize("path", [
        "..", "../..", "/..", "/../../../../etc/cron.d/x", "Users/../../../x.plist",
        "..\\..\\..\\x.plist", "/Users/alice/../../../../x.plist", "./../x", "a/../../b",
        "/Users/.. /x.plist", "/Users/ ../x.plist", "....//....//x.plist",
    ])
    def test_copy_cannot_leave_the_partition_folder(self, path, tmp_path):
        plists_dir = tmp_path / "output" / "plists"
        partition_dir = (plists_dir / "p1").resolve()

        target = (plists_dir / plist_output_path(path, 1)).resolve()

        assert partition_dir in target.parents
        assert ".." not in plist_output_path(path, 1).split("/")

    def test_long_part_is_cut_to_a_file_name_length(self):
        result = plist_output_path("/Applications/" + "x" * 400 + "/Contents/Info.plist", 1)

        # 200 bytes of the name, "~" and the eight characters of the hash
        assert [len(part) for part in result.split("/")] == [2, 12, 209, 8, 10]

    def test_long_part_that_is_not_ascii_fits_into_a_file_name(self, tmp_path):
        """A folder name of 255 two-byte characters is valid in the evidence."""
        result = plist_output_path("/Applications/" + "ü" * 255 + ".app/Contents/Info.plist", 1)

        assert max(len(part.encode()) for part in result.split("/")) <= 209
        target = tmp_path / result
        target.parent.mkdir(parents=True)
        target.write_bytes(b"plist")


# ---------------------------------------------------------------------------
# Extraction from two partitions
# ---------------------------------------------------------------------------

class TestTwoPartitions:
    @pytest.fixture
    def run(self, two_systems, contents, opened, open_fs, extractor, output_dir, config, collector):
        callbacks = mock_callbacks()
        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)
        return SimpleNamespace(
            ok=ok, manifest=read_manifest(output_dir), callbacks=callbacks, expected=two_systems,
            contents=contents, open_fs=open_fs, opened=opened, output_dir=output_dir, collector=collector,
        )

    def test_run_ends_ok(self, run):
        assert run.ok is True
        assert run.manifest["status"] == "ok"
        assert run.manifest["notes"] == []
        assert finish_status(run.collector) == "success"
        assert run.collector.report_discovered.call_args.kwargs == {"plists": 5}
        run.collector.report_failed.assert_not_called()

    def test_plists_of_both_partitions_are_copied(self, run):
        files = run.manifest["files"]

        assert sorted((f["partition_index"], f["original_path"]) for f in files) == sorted(run.expected)
        assert {f["copy_status"] for f in files} == {"ok"}

    def test_copies_are_below_the_folder_of_their_partition(self, run):
        for entry in run.manifest["files"]:
            partition, path = entry["partition_index"], entry["original_path"]
            assert entry["local_path"] == f"p{partition}{path}"
            assert entry["local_filename"] == f"plists/p{partition}{path}"

        assert files_below(run.output_dir / "plists") == sorted(
            f"p{partition}{path}" for partition, path in run.expected
        )

    def test_each_copy_has_the_content_and_hash_of_its_partition(self, run):
        for entry in run.manifest["files"]:
            content = run.contents[(entry["partition_index"], entry["original_path"])]
            assert (run.output_dir / "plists" / entry["local_path"]).read_bytes() == content
            assert entry["sha256"] == hashlib.sha256(content).hexdigest()
            assert entry["md5"] == hashlib.md5(content).hexdigest()
            assert entry["size"] == entry["size_bytes"] == len(content)

    def test_entries_have_inode_and_parser(self, run):
        by_key = {(f["partition_index"], f["original_path"]): f for f in run.manifest["files"]}

        assert by_key[(1, SYSTEM_VERSION)]["inode"] == 51
        assert by_key[(2, SYSTEM_VERSION)]["inode"] == 54
        assert by_key[(2, QUARANTINE)]["inode"] == 99
        assert by_key[(1, SYSTEM_VERSION)]["parser"] == "system_version"
        assert by_key[(2, FINDER)]["parser"] == "finder_preferences"
        assert by_key[(2, QUARANTINE)]["parser"] == "quarantine_events"

    def test_plist_below_another_folder_is_not_copied(self, run):
        assert BACKUP not in [f["original_path"] for f in run.manifest["files"]]
        assert BACKUP not in run.open_fs.read_paths + run.opened[2].read_paths

    def test_each_partition_is_read_only_for_its_own_files(self, run):
        assert sorted(run.open_fs.read_paths) == sorted([SYSTEM_VERSION, FINDER])
        assert sorted(run.opened[2].read_paths) == sorted(
            [SYSTEM_VERSION, FINDER, QUARANTINE, *quarantine_companions(QUARANTINE)]
        )
        # Listed on partition 2 only: never read from the open partition
        assert QUARANTINE not in run.open_fs.read_paths
        assert set(run.opened) == {2} and run.opened[2].closed is True

    def test_no_filesystem_is_searched(self, run):
        for fs in (run.open_fs, run.opened[2]):
            assert fs.scanned_patterns == []
            assert fs.walked_paths == []

    def test_extracted_files_has_one_row_per_copied_plist(self, run, evidence_db, evidence_id):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, sha256, md5, size_bytes, dest_rel_path, "
            "dest_filename, status, source_inode, run_id FROM extracted_files "
            "WHERE evidence_id = ? AND extractor_name = ?",
            (evidence_id, NAME),
        ).fetchall()

        assert sorted((row[1], row[0]) for row in rows) == sorted(run.expected)
        for source_path, partition, sha256, md5, size, rel_path, filename, status, inode, run_id in rows:
            content = run.contents[(partition, source_path)]
            assert sha256 == hashlib.sha256(content).hexdigest()
            assert md5 == hashlib.md5(content).hexdigest()
            assert size == len(content)
            assert rel_path == f"plists/p{partition}{source_path}"
            assert (run.output_dir / rel_path).read_bytes() == content
            assert filename == source_path.rsplit("/", 1)[-1]
            assert status == "ok"
            assert inode is not None
            assert run_id == run.manifest["run_id"]


class TestExtractionEndings:
    @pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
    def test_cancelled_run_is_recorded_and_not_reused(
        self, two_systems, opened, open_fs, extractor, output_dir, config, collector, cancelled, status,
    ):
        callbacks = mock_callbacks()
        if cancelled:
            callbacks.is_cancelled = cancel_after(2)  # partition 1, its first plist

        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == status
        assert has_reusable_output(extractor, output_dir) is not cancelled
        assert finish_status(collector) == ("cancelled" if cancelled else "success")
        if cancelled:
            assert "Extraction cancelled by user" in manifest["notes"]
            assert len(manifest["files"]) == 1
            assert len(files_below(output_dir / "plists")) == 1
            assert opened == {}

    def test_plist_that_cannot_be_copied(
        self, roots, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        put(roots[1], SYSTEM_VERSION, system_version(1))
        add_to_file_list(evidence_db, evidence_id, SYSTEM_VERSION, 1, inode="11")
        add_to_file_list(evidence_db, evidence_id, FINDER, 1, inode="12")  # not on the partition

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        by_path = {f["original_path"]: f for f in manifest["files"]}
        assert by_path[SYSTEM_VERSION]["copy_status"] == "ok"
        failed = by_path[FINDER]
        assert failed["copy_status"] == "error" and failed["error_message"]
        assert failed["partition_index"] == 1
        assert "local_path" not in failed and "sha256" not in failed
        assert files_below(output_dir / "plists") == [f"p1{SYSTEM_VERSION}"]
        assert collector.report_discovered.call_args.kwargs == {"plists": 1}
        assert collector.report_failed.call_args.kwargs == {"plists": 1}
        assert finish_status(collector) == "partial"

        rows = evidence_db.execute(
            "SELECT source_path, partition_index, status FROM extracted_files "
            "WHERE extractor_name = ? ORDER BY source_path",
            (NAME,),
        ).fetchall()
        assert [tuple(row) for row in rows] == [(SYSTEM_VERSION, 1, "ok"), (FINDER, 1, "error")]

    def test_unreadable_partition_is_skipped(
        self, two_systems, monkeypatch, open_fs, extractor, output_dir, config, collector,
    ):
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        assert {f["partition_index"] for f in manifest["files"]} == {1}
        assert sorted(s["logical_path"] for s in manifest["skipped_files"]) == sorted(
            [SYSTEM_VERSION, FINDER, QUARANTINE]
        )
        assert sorted(open_fs.read_paths) == sorted([SYSTEM_VERSION, FINDER])

    def test_path_with_dots_stays_inside_the_output_folder(
        self, roots, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector, tmp_path,
    ):
        # "Users/.." is one folder for the pattern Users/*/Library/Preferences/...
        listed_path = "/Users/../Library/Preferences/com.apple.finder.plist"
        put(roots[1], "/Library/Preferences/com.apple.finder.plist", finder(1))
        add_to_file_list(evidence_db, evidence_id, listed_path, 1)
        before = set(files_below(tmp_path))

        extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        [entry] = manifest["files"]
        assert entry["original_path"] == listed_path
        written = set(files_below(tmp_path)) - before
        prefix = output_dir.relative_to(tmp_path).as_posix()
        local_path = f"p1/Users/{changed('_', '..')}/Library/Preferences/com.apple.finder.plist"
        allowed = {f"{prefix}/manifest.json", f"{prefix}/plists/{local_path}"}
        assert written <= allowed
        if entry["copy_status"] == "ok":
            assert entry["local_path"] == local_path

    def test_no_plist_in_the_file_list(
        self, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        add_to_file_list(evidence_db, evidence_id, "/Data/readme.txt", 1)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "skipped"
        assert manifest["files"] == []
        assert manifest["notes"] == ["No macOS plist files found in the file list"]
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert finish_status(collector) == "success"

    def test_cancel_while_the_file_list_was_searched_and_no_plist_found(
        self, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        """A cancel during the file list query that found nothing ends cancelled (#190)."""
        add_to_file_list(evidence_db, evidence_id, "/Data/readme.txt", 1)
        callbacks = mock_callbacks()
        callbacks.is_cancelled.return_value = True

        extractor.run_extraction(open_fs, output_dir, config, callbacks)

        manifest = read_manifest(output_dir)
        assert manifest["status"] == "cancelled"
        assert manifest["notes"] == ["Extraction cancelled by user"]
        assert manifest["files"] == []
        assert finish_status(collector) == "cancelled"

    def test_no_file_list_ends_with_error_and_searches_nothing(
        self, roots, open_fs, extractor, output_dir, config, collector,
    ):
        put(roots[1], SYSTEM_VERSION, system_version(1))
        callbacks = mock_callbacks()

        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

        assert ok is False
        assert read_manifest(output_dir)["status"] == "error"
        assert callbacks.on_error.call_args.args[0] == "File list required"
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert files_below(output_dir) == ["manifest.json"]
        assert has_reusable_output(extractor, output_dir) is False
        assert finish_status(collector) == "error"


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

def manifest_entry(output_dir: Path, path: str, partition, parser: str, content: bytes, **overrides) -> dict:
    """Manifest entry of a copied plist, as the extraction writes it; the copy is created."""
    local_path = plist_output_path(path, partition)
    target = output_dir / "plists" / local_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    entry = {
        "original_path": path,
        "logical_path": path,
        "partition_index": partition,
        "inode": 11,
        "parser": parser,
        "artifact_type": "macOS plist",
        "copy_status": "ok",
        "local_path": local_path,
        "local_filename": f"plists/{local_path}",
        "size": len(content),
        "size_bytes": len(content),
        "md5": hashlib.md5(content).hexdigest(),
        "sha256": hashlib.sha256(content).hexdigest(),
    }
    entry.update(overrides)
    return entry


def write_manifest(output_dir: Path, files: list[dict], **extra) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    manifest = {"run_id": "run-1", "extractor": "macos_plist", "status": "ok", "notes": [], "files": files}
    manifest.update(extra)
    (output_dir / "manifest.json").write_text(json.dumps(manifest))


class TestIngestion:
    def ingest(self, extractor, output_dir, evidence_db, evidence_id, config):
        callbacks = mock_callbacks()
        ok = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, callbacks)
        return ok, callbacks

    def test_same_finding_on_two_partitions_gives_two_rows(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        same = plistlib.dumps({"ProductName": "macOS", "ProductVersion": "14.1"})
        write_manifest(output_dir, [
            manifest_entry(output_dir, SYSTEM_VERSION, 1, "system_version", same),
            manifest_entry(output_dir, SYSTEM_VERSION, 2, "system_version", same),
        ])

        ok, _ = self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert ok.status == "success"
        assert indicator_rows(evidence_db) == [
            (1, "system:os_version_macos", "macOS 14.1", SYSTEM_VERSION),
            (2, "system:os_version_macos", "macOS 14.1", SYSTEM_VERSION),
        ]

    def test_every_row_has_the_partition_of_its_plist(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector, tmp_path,
    ):
        write_manifest(output_dir, [
            manifest_entry(output_dir, SYSTEM_VERSION, 1, "system_version", system_version(1)),
            manifest_entry(output_dir, FINDER, 1, "finder_preferences", finder(1)),
            manifest_entry(output_dir, SYSTEM_VERSION, 2, "system_version", system_version(2)),
            manifest_entry(output_dir, FINDER, 2, "finder_preferences", finder(2)),
            manifest_entry(output_dir, QUARANTINE, 2, "quarantine_events", quarantine_db(tmp_path, 2)),
        ])

        ok, _ = self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert ok.status == "success"
        rows = indicator_rows(evidence_db)
        assert [(row[0], row[1], row[3]) for row in rows] == [
            (1, "system:os_version_macos", SYSTEM_VERSION),
            (1, "user_activity:finder_prefs", FINDER),
            (2, "system:os_version_macos", SYSTEM_VERSION),
            (2, "user_activity:finder_prefs", FINDER),
            (2, "user_activity:quarantine_events", QUARANTINE),
        ]
        # The value comes from the copy of the same partition
        assert rows[0][2] == "macOS 14.1 (B1)" and rows[2][2] == "macOS 13.6 (B2)"
        assert "partition 1" in rows[1][2] and "partition 2" in rows[3][2]
        quarantine = evidence_db.execute(
            "SELECT extra_json FROM os_indicators WHERE type = 'user_activity:quarantine_events'"
        ).fetchone()[0]
        assert "partition2.example" in quarantine
        assert evidence_db.execute(
            "SELECT COUNT(*) FROM os_indicators WHERE partition_index IS NULL"
        ).fetchone()[0] == 0

    def test_partition_zero_is_stored_as_zero(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        write_manifest(output_dir, [
            manifest_entry(output_dir, SYSTEM_VERSION, 0, "system_version", system_version(1)),
        ])

        self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert [row[0] for row in indicator_rows(evidence_db)] == [0]

    def test_entry_that_was_not_copied_is_skipped(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        failed = {
            "original_path": SYSTEM_VERSION,
            "logical_path": SYSTEM_VERSION,
            "partition_index": 2,
            "inode": 12,
            "parser": "system_version",
            "artifact_type": "macOS plist",
            "copy_status": "error",
            "error_message": "read error",
            "error": "read error",
        }
        write_manifest(
            output_dir,
            [failed, manifest_entry(output_dir, SYSTEM_VERSION, 1, "system_version", system_version(1))],
            status="partial",
        )

        ok, callbacks = self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert ok.status == "success"
        assert [row[0] for row in indicator_rows(evidence_db)] == [1]
        summary = json.loads((output_dir / "ingestion_macos_plist.json").read_text())
        assert summary["indicators_inserted"] == 1
        assert summary["errors"] == 0
        assert finish_status(collector) == "ok"

    def test_error_entry_is_skipped_even_with_a_file_of_an_earlier_run(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        stale = manifest_entry(
            output_dir, SYSTEM_VERSION, 2, "system_version", system_version(2),
            copy_status="error", error_message="read error",
        )
        write_manifest(output_dir, [stale], status="partial")

        ok, _ = self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert ok.status == "success"
        assert indicator_rows(evidence_db) == []

    def test_manifest_from_before_the_change_gives_partition_null(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        plists_dir = output_dir / "plists"
        old_paths = {
            "System/Library/CoreServices/SystemVersion.plist": ("system_version", system_version(1)),
            "Users/alice/Library/Preferences/com.apple.finder.plist": ("finder_preferences", finder(1)),
        }
        files = []
        for path, (parser, content) in old_paths.items():
            target = plists_dir / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            files.append({"original_path": path, "local_path": path, "parser": parser, "size": len(content)})
        (output_dir / "manifest.json").write_text(json.dumps({
            "run_id": "20261101_120000_abcdef12",
            "timestamp": "2026-11-01T12:00:00+00:00",
            "extractor": "macos_plist",
            "version": "0.50.0",
            "patterns_scanned": ["System/Library/CoreServices/SystemVersion.plist"],
            "files": files,
        }))

        ok, _ = self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert ok.status == "success"
        rows = indicator_rows(evidence_db)
        assert [(row[0], row[1], row[3]) for row in rows] == [
            (None, "system:os_version_macos", "System/Library/CoreServices/SystemVersion.plist"),
            (None, "user_activity:finder_prefs", "Users/alice/Library/Preferences/com.apple.finder.plist"),
        ]
        assert rows[0][2] == "macOS 14.1 (B1)"

    def test_second_ingestion_replaces_the_rows_of_the_run(
        self, extractor, output_dir, evidence_db, evidence_id, config, collector,
    ):
        write_manifest(output_dir, [
            manifest_entry(output_dir, SYSTEM_VERSION, 1, "system_version", system_version(1)),
            manifest_entry(output_dir, SYSTEM_VERSION, 2, "system_version", system_version(2)),
        ])

        self.ingest(extractor, output_dir, evidence_db, evidence_id, config)
        self.ingest(extractor, output_dir, evidence_db, evidence_id, config)

        assert [row[0] for row in indicator_rows(evidence_db)] == [1, 2]


class TestExtractionThenIngestion:
    def test_rows_have_the_partition_of_the_plist_they_come_from(
        self, two_systems, opened, open_fs, extractor, output_dir, config, collector,
        evidence_db, evidence_id,
    ):
        assert extractor.run_extraction(open_fs, output_dir, config, mock_callbacks()) is True
        callbacks = mock_callbacks()

        ok = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, callbacks)

        assert ok.status == "success"
        callbacks.on_error.assert_not_called()
        rows = indicator_rows(evidence_db)
        assert [(row[0], row[1], row[3]) for row in rows] == [
            (1, "system:os_version_macos", SYSTEM_VERSION),
            (1, "user_activity:finder_prefs", FINDER),
            (2, "system:os_version_macos", SYSTEM_VERSION),
            (2, "user_activity:finder_prefs", FINDER),
            (2, "user_activity:quarantine_events", QUARANTINE),
        ]
        assert rows[0][2] == "macOS 14.1 (B1)"
        assert rows[2][2] == "macOS 13.6 (B2)"
        summary = json.loads((output_dir / "ingestion_macos_plist.json").read_text())
        assert summary["errors"] == 0 and summary["indicators_inserted"] == 5


# ---------------------------------------------------------------------------
# One partition: the same files and the same rows as before
# ---------------------------------------------------------------------------

HANDLERS = {"LSHandlers": [
    {"LSHandlerURLScheme": "http", "LSHandlerRoleAll": "com.google.chrome"},
    {"LSHandlerURLScheme": "https", "LSHandlerRoleAll": "com.google.chrome"},
    {"LSHandlerURLScheme": "mailto", "LSHandlerRoleAll": "com.apple.mail"},
]}

# One file for each entry of PLIST_SEARCH_PATTERNS: pattern -> (path on the image, plist content).
# The quarantine database is not a plist; its content is made in the fixture.
ONE_OF_EACH = {
    "System/Library/CoreServices/SystemVersion.plist": (
        "/System/Library/CoreServices/SystemVersion.plist",
        {"ProductName": "macOS", "ProductVersion": "14.1", "ProductBuildVersion": "23B74"},
    ),
    "Library/Preferences/com.apple.SystemProfiler.plist": (
        "/Library/Preferences/com.apple.SystemProfiler.plist",
        {"CPU Names": {"arm64e": "Apple M1 Pro"}, "Model Name": "MacBook Pro"},
    ),
    "Library/Preferences/SystemConfiguration/preferences.plist": (
        "/Library/Preferences/SystemConfiguration/preferences.plist",
        {
            "System": {"System": {"ComputerName": "MacBook-Pro"}},
            "NetworkServices": {"AAAA-BBBB": {"UserDefinedName": "Wi-Fi", "IPv4": {"ConfigMethod": "DHCP"}}},
        },
    ),
    "Library/Preferences/.GlobalPreferences.plist": (
        "/Library/Preferences/.GlobalPreferences.plist",
        {"AppleTimezone": "Europe/Berlin", "AppleLocale": "de_DE", "AppleLanguages": ["de-DE", "en-US"]},
    ),
    "Applications/*/Contents/Info.plist": (
        "/Applications/Safari.app/Contents/Info.plist",
        {"CFBundleName": "Safari", "CFBundleShortVersionString": "17.2", "CFBundleIdentifier": "com.apple.Safari"},
    ),
    "var/db/receipts/*.plist": (
        "/var/db/receipts/com.apple.pkg.CLTools_Executables.plist",
        {
            "PackageIdentifier": "com.apple.pkg.CLTools_Executables",
            "PackageVersion": "15.0.0.0.1.1694021235",
            "InstallProcessName": "installer",
        },
    ),
    "Users/*/Library/Preferences/com.apple.LaunchServices.plist": (
        "/Users/alice/Library/Preferences/com.apple.LaunchServices.plist", HANDLERS,
    ),
    "Users/*/Library/Preferences/com.apple.recentitems.plist": (
        "/Users/alice/Library/Preferences/com.apple.recentitems.plist",
        {"RecentDocuments": {"CustomListItems": [{"Name": "report.pdf"}, {"Name": "budget.xlsx"}]}},
    ),
    "Users/*/Library/Preferences/com.apple.finder.plist": (
        "/Users/alice/Library/Preferences/com.apple.finder.plist",
        {"FXRecentFolders": [{"name": "Documents"}, {"name": "Downloads"}], "AppleShowAllFiles": True},
    ),
    "Users/*/Library/Preferences/com.apple.Spotlight.plist": (
        "/Users/alice/Library/Preferences/com.apple.Spotlight.plist",
        {"UserShortcuts": {"password": {"DISPLAY_NAME": "password"}, "budget": {"DISPLAY_NAME": "budget report"}}},
    ),
    "Users/*/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2": (
        "/Users/alice/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2", None,
    ),
    "Users/*/Library/Preferences/com.apple.LaunchServices/com.apple.launchservices.secure.plist": (
        "/Users/alice/Library/Preferences/com.apple.LaunchServices/com.apple.launchservices.secure.plist",
        HANDLERS,
    ),
}

# Files that look like one of the kinds and are not at its place
NEAR_MISSES = [
    # The same path one folder deeper
    *(f"/Backup{path}" for path, _content in ONE_OF_EACH.values()),
    # One folder too many, or too few, inside the pattern
    "/Applications/Utilities/Terminal.app/Contents/Info.plist",
    "/Applications/Safari.app/Contents/Resources/Info.plist",
    "/Applications/Info.plist",
    "/var/db/receipts/sub/com.apple.pkg.Core.plist",
    "/var/db/receipts/com.apple.pkg.Core.bom",
    "/Users/alice/Library/Preferences/ByHost/com.apple.finder.plist",
    "/Users/Library/Preferences/com.apple.finder.plist",
    "/Users/alice/Library/Preferences/com.apple.dock.plist",
    "/Users/alice/Library/Preferences/com.apple.finder.plist.lockfile",
    "/System/Library/CoreServices/ServerVersion.plist",
]

ROW_COLUMNS = ("type", "name", "value", "path", "hive", "confidence", "provenance", "extra_json", "run_id")


class TestSinglePartition:
    """An image with one partition: what was copied and ingested before #93 still is."""

    @pytest.fixture
    def one_of_each(self, tmp_path, roots, evidence_db, evidence_id):
        """The image: one file per pattern and the near-misses. Returns path -> content."""
        from extractors.system.macos_plist.extractor import PLIST_SEARCH_PATTERNS

        # A new pattern needs a file here
        assert list(ONE_OF_EACH) == [pattern for pattern, _parser in PLIST_SEARCH_PATTERNS]
        assert len(ONE_OF_EACH) == 12

        contents = {}
        for path, plist in ONE_OF_EACH.values():
            contents[path] = quarantine_db(tmp_path, 1) if plist is None else plistlib.dumps(plist)
        inode = 500
        for path, content in contents.items():
            inode += 1
            put(roots[1], path, content)
            add_to_file_list(evidence_db, evidence_id, path, 1, inode=str(inode))
        for path in NEAR_MISSES:
            put(roots[1], path, plistlib.dumps({"ProductVersion": "0.0", "near": "miss"}))
            add_to_file_list(evidence_db, evidence_id, path, 1)
        return contents

    @pytest.fixture
    def extracted(self, one_of_each, open_fs, extractor, output_dir, config, collector):
        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())
        return SimpleNamespace(
            ok=ok, manifest=read_manifest(output_dir), contents=one_of_each, open_fs=open_fs,
            output_dir=output_dir,
        )

    def test_every_kind_of_file_is_copied_once(self, extracted):
        files = extracted.manifest["files"]

        assert extracted.ok is True
        assert extracted.manifest["status"] == "ok" and extracted.manifest["notes"] == []
        assert sorted(f["original_path"] for f in files) == sorted(extracted.contents)
        assert len(files) == 12
        assert {f["copy_status"] for f in files} == {"ok"}
        assert {f["partition_index"] for f in files} == {1}
        for entry in files:
            content = extracted.contents[entry["original_path"]]
            assert (extracted.output_dir / "plists" / entry["local_path"]).read_bytes() == content
            assert entry["sha256"] == hashlib.sha256(content).hexdigest()

    def test_each_entry_has_the_parser_of_its_pattern(self, extracted):
        from extractors.system.macos_plist.extractor import PLIST_SEARCH_PATTERNS

        parser_of_path = {
            ONE_OF_EACH[pattern][0]: parser for pattern, parser in PLIST_SEARCH_PATTERNS
        }

        assert {f["original_path"]: f["parser"] for f in extracted.manifest["files"]} == parser_of_path
        # Twelve patterns, twelve parsers
        assert len(set(parser_of_path.values())) == 12

    def test_nothing_else_is_copied(self, extracted):
        copied = [f["original_path"] for f in extracted.manifest["files"]]

        for path in NEAR_MISSES:
            assert path not in copied, path
            assert path not in extracted.open_fs.read_paths, path
        quarantine = next(path for path in extracted.contents if path.endswith("QuarantineEventsV2"))
        assert sorted(extracted.open_fs.read_paths) == sorted(
            [*extracted.contents, *quarantine_companions(quarantine)]
        )
        assert files_below(extracted.output_dir / "plists") == sorted(f"p1{path}" for path in extracted.contents)
        assert extracted.open_fs.scanned_patterns == []

    def test_extracted_files_has_one_row_per_file(self, extracted, evidence_db):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, status FROM extracted_files WHERE extractor_name = ?",
            (NAME,),
        ).fetchall()

        assert sorted(tuple(row) for row in rows) == sorted((path, 1, "ok") for path in extracted.contents)

    def test_ingestion_gives_the_rows_of_the_parsers_and_only_adds_the_partition(
        self, extracted, extractor, config, collector, evidence_db, evidence_id, tmp_path,
    ):
        from extractors.system.macos_plist import parsers

        run_id = extracted.manifest["run_id"]
        expected = []
        for entry in extracted.manifest["files"]:
            path = entry["original_path"]
            parse = getattr(parsers, f"parse_{entry['parser']}")
            if entry["parser"] == "quarantine_events":
                source = tmp_path / "quarantine-direct.sqlite"
                source.write_bytes(extracted.contents[path])
                records = parse(str(source), path, run_id)
            else:
                records = parse(plistlib.loads(extracted.contents[path]), path, run_id)
            assert records, f"{entry['parser']} gave no indicator for {path}"
            expected.extend(tuple(record.get(column) for column in ROW_COLUMNS) for record in records)

        callbacks = mock_callbacks()
        ok = extractor.run_ingestion(extracted.output_dir, evidence_db, evidence_id, config, callbacks)

        assert ok.status == "success"
        callbacks.on_error.assert_not_called()
        rows = evidence_db.execute(
            f"SELECT {', '.join(ROW_COLUMNS)}, partition_index FROM os_indicators WHERE evidence_id = ?",
            (evidence_id,),
        ).fetchall()
        # The same rows as the parsers give ...
        assert sorted(tuple(row)[:-1] for row in rows) == sorted(expected)
        assert len(rows) == len(expected) >= 12
        # ... and the partition of the one partition in every row
        assert {row[-1] for row in rows} == {1}
        assert {row[3] for row in rows} == set(extracted.contents)  # path: the evidence path of each file
        summary = json.loads((extracted.output_dir / "ingestion_macos_plist.json").read_text())
        assert summary["errors"] == 0 and summary["indicators_inserted"] == len(expected)

    def test_os_indicators_has_no_other_new_column(self, evidence_db):
        columns = [row[1] for row in evidence_db.execute("PRAGMA table_info(os_indicators)")]

        # discovered_by: added for every shared table by migration 0016 (#155)
        assert columns == [
            "id", "evidence_id", "type", "name", "value", "path", "hive", "confidence",
            "detected_at_utc", "provenance", "extra_json", "run_id", "partition_index",
            "discovered_by",
        ]
