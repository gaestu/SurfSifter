"""Registry Reader: hives of every partition (issue #93).

Registry Reader searched only the open partition. It now finds the hives
through the file list on every partition, copies each one from its partition
and records the partition in the manifest, in ``extracted_files`` and in every
``os_indicators`` row. Two directories stand for partitions 1 and 2 of an EWF
image; partition 1 is the open one.
"""
from __future__ import annotations

import fnmatch
import hashlib
import json
import re
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import has_reusable_output
from extractors.system.registry import ingestion
from extractors.system.registry.parser import RegistryFinding
from extractors.system.registry.worker import STANDARD_HIVE_PATTERNS, hive_output_name
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

NAME = "system_registry"

SYSTEM = "/Windows/System32/config/SYSTEM"
SOFTWARE = "/Windows/System32/config/SOFTWARE"
SAM = "/Windows/System32/config/SAM"
SECURITY = "/Windows/System32/config/SECURITY"
NTUSER = "/Users/alice/NTUSER.DAT"
USRCLASS = "/Users/alice/AppData/Local/Microsoft/Windows/UsrClass.dat"
HIVES = {
    SYSTEM: "SYSTEM", SOFTWARE: "SOFTWARE", SAM: "SAM", SECURITY: "SECURITY",
    NTUSER: "NTUSER", USRCLASS: "USRCLASS",
}
OLD_INSTALLATION = "/Windows.old/Windows/System32/config/SYSTEM"
# Listed on partition 2 only; a file with this path is on both partitions
NTUSER_BOB = "/Users/bob/NTUSER.DAT"

# The patterns of Registry Reader before #93 (evidence_fs.iter_paths)
PATTERNS_BEFORE_93 = [
    "[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SYSTEM",
    "[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SOFTWARE",
    "[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SAM",
    "[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SECURITY",
    "[Ww][Ii][Nn][Nn][Tt]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SYSTEM",
    "[Ww][Ii][Nn][Nn][Tt]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SOFTWARE",
    "[Ww][Ii][Nn][Nn][Tt]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SAM",
    "[Ww][Ii][Nn][Nn][Tt]/[Ss][Yy][Ss][Tt][Ee][Mm]32/[Cc][Oo][Nn][Ff][Ii][Gg]/SECURITY",
    "[Uu][Ss][Ee][Rr][Ss]/*/NTUSER.DAT",
    "[Uu][Ss][Ee][Rr][Ss]/*/[Aa][Pp][Pp][Dd][Aa][Tt][Aa]/[Ll][Oo][Cc][Aa][Ll]/[Mm][Ii][Cc][Rr][Oo][Ss][Oo][Ff][Tt]/[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/UsrClass.dat",
    "[Dd][Oo][Cc][Uu][Mm][Ee][Nn][Tt][Ss] and [Ss][Ee][Tt][Tt][Ii][Nn][Gg][Ss]/*/NTUSER.DAT",
    "[Dd][Oo][Cc][Uu][Mm][Ee][Nn][Tt][Ss] and [Ss][Ee][Tt][Tt][Ii][Nn][Gg][Ss]/*/[Ll][Oo][Cc][Aa][Ll] [Ss][Ee][Tt][Tt][Ii][Nn][Gg][Ss]/[Aa][Pp][Pp][Ll][Ii][Cc][Aa][Tt][Ii][Oo][Nn] [Dd][Aa][Tt][Aa]/[Mm][Ii][Cc][Rr][Oo][Ss][Oo][Ff][Tt]/[Ww][Ii][Nn][Dd][Oo][Ww][Ss]/UsrClass.dat",
]


def content_of(path: str, partition: int) -> bytes:
    return f"hive {path} of partition {partition}".encode()


def put(root: Path, path: str, content: bytes) -> None:
    write_file(root, path.lstrip("/"), content)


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
    """Status the statistics run was finished with."""
    collector.finish_run.assert_called_once()
    call = collector.finish_run.call_args
    return call.kwargs["status"] if "status" in call.kwargs else call.args[2]


def matched_before_93(path: str) -> bool:
    """Whether the old patterns matched a path: segment by segment, without case."""
    segments = path.strip("/").lower().split("/")
    for pattern in PATTERNS_BEFORE_93:
        pattern_segments = pattern.lower().split("/")
        if len(pattern_segments) == len(segments) and all(
            fnmatch.fnmatchcase(segment, pattern_segment)
            for segment, pattern_segment in zip(segments, pattern_segments)
        ):
            return True
    return False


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
    return tmp_path / "case" / "evidences" / "EVID" / "registry"


@pytest.fixture
def two_installations(roots, evidence_db, evidence_id):
    """Both partitions have every hive at the same path, with their own content."""
    inode = 100
    for index in (1, 2):
        for path in HIVES:
            inode += 1
            put(roots[index], path, content_of(path, index))
            add_to_file_list(evidence_db, evidence_id, path, index, inode=str(inode))
        put(roots[index], NTUSER_BOB, content_of(NTUSER_BOB, index))
        put(roots[index], OLD_INSTALLATION, content_of(OLD_INSTALLATION, index))
    add_to_file_list(evidence_db, evidence_id, NTUSER_BOB, 2, inode="300")
    add_to_file_list(evidence_db, evidence_id, OLD_INSTALLATION, 1, inode="400")
    add_to_file_list(evidence_db, evidence_id, OLD_INSTALLATION, 2, inode="401")
    # Files that are not hives
    add_to_file_list(evidence_db, evidence_id, "/Windows/System32/config/SYSTEM.LOG1", 1)
    add_to_file_list(evidence_db, evidence_id, "/Users/alice/Desktop/notes.txt", 2)


# ---------------------------------------------------------------------------
# Name of a copy
# ---------------------------------------------------------------------------

class TestHiveOutputName:
    def test_partition_hive_and_hash_of_the_path(self):
        name = hive_output_name(SYSTEM, 2, "SYSTEM")

        assert name == f"p2_SYSTEM_{hashlib.sha256(SYSTEM.encode()).hexdigest()[:8]}.hive"
        assert re.fullmatch(r"p2_SYSTEM_[0-9a-f]{8}\.hive", name)

    def test_same_path_on_two_partitions(self):
        assert hive_output_name(SYSTEM, 1, "SYSTEM") != hive_output_name(SYSTEM, 2, "SYSTEM")

    def test_two_users_on_one_partition(self):
        assert hive_output_name(NTUSER, 1, "NTUSER") != hive_output_name(NTUSER_BOB, 1, "NTUSER")

    def test_name_is_the_same_in_every_run(self):
        assert hive_output_name(NTUSER, 1, "NTUSER") == hive_output_name(NTUSER, 1, "NTUSER")

    @pytest.mark.parametrize("path", ["/Users/../NTUSER.DAT", "/Users/a\x00b/NTUSER.DAT", "/Users/\udcff/NTUSER.DAT"])
    def test_name_holds_nothing_of_the_path(self, path):
        assert re.fullmatch(r"p1_NTUSER_[0-9a-f]{8}\.hive", hive_output_name(path, 1, "NTUSER"))


# ---------------------------------------------------------------------------
# Extraction from two partitions
# ---------------------------------------------------------------------------

class TestTwoPartitions:
    @pytest.fixture
    def run(self, two_installations, opened, open_fs, extractor, output_dir, config, collector):
        callbacks = mock_callbacks()
        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)
        return SimpleNamespace(
            ok=ok, manifest=read_manifest(output_dir), callbacks=callbacks,
            open_fs=open_fs, opened=opened, output_dir=output_dir, collector=collector,
        )

    def test_run_ends_ok(self, run):
        assert run.ok is True
        assert run.manifest["status"] == "ok"
        assert run.manifest["notes"] == []
        assert "skipped_files" not in run.manifest
        assert finish_status(run.collector) == "success"
        assert run.collector.report_discovered.call_args.kwargs == {"hives": 13}
        run.collector.report_failed.assert_not_called()

    def test_every_hive_of_both_partitions_is_copied(self, run):
        entries = run.manifest["extracted_hives"]

        assert sorted((e["partition_index"], e["original_path"]) for e in entries) == sorted(
            [(index, path) for index in (1, 2) for path in HIVES] + [(2, NTUSER_BOB)]
        )
        assert {e["copy_status"] for e in entries} == {"ok"}

    def test_each_copy_has_the_content_and_hash_of_its_partition(self, run):
        for entry in run.manifest["extracted_hives"]:
            content = content_of(entry["original_path"], entry["partition_index"])
            assert (run.output_dir / entry["local_path"]).read_bytes() == content
            assert entry["sha256"] == hashlib.sha256(content).hexdigest()
            assert entry["md5"] == hashlib.md5(content).hexdigest()
            assert entry["size"] == len(content)

    def test_same_path_gives_two_copies_with_different_hashes(self, run):
        system = [e for e in run.manifest["extracted_hives"] if e["original_path"] == SYSTEM]

        assert [e["partition_index"] for e in system] == [1, 2]
        assert system[0]["sha256"] != system[1]["sha256"]
        assert system[0]["local_path"] != system[1]["local_path"]

    def test_names_start_with_the_partition(self, run):
        for entry in run.manifest["extracted_hives"]:
            partition = entry["partition_index"]
            logical = HIVES.get(entry["original_path"], "NTUSER")
            assert entry["logical_hive"] == logical
            assert entry["local_path"] == "hives/" + hive_output_name(
                entry["original_path"], partition, logical
            )
            assert Path(entry["local_path"]).name.startswith(f"p{partition}_{logical}_")

        copies = sorted(path.name for path in (run.output_dir / "hives").iterdir())
        assert len(copies) == 13
        assert len([name for name in copies if name.startswith("p1_")]) == 6
        assert len([name for name in copies if name.startswith("p2_")]) == 7

    def test_entries_have_inode_and_file_name(self, run):
        by_key = {(e["partition_index"], e["original_path"]): e for e in run.manifest["extracted_hives"]}

        assert by_key[(1, SYSTEM)]["inode"] == 101
        assert by_key[(2, SYSTEM)]["inode"] == 107
        assert by_key[(2, NTUSER_BOB)]["inode"] == 300
        assert by_key[(1, USRCLASS)]["filename"] == "UsrClass.dat"

    def test_hives_scanned_lists_path_and_partition(self, run):
        scanned = run.manifest["hives_scanned"]

        assert len(scanned) == 13
        assert {"path": SYSTEM, "partition_index": 1} in scanned
        assert {"path": SYSTEM, "partition_index": 2} in scanned
        assert {"path": NTUSER_BOB, "partition_index": 2} in scanned

    def test_hive_of_an_old_installation_is_not_exported(self, run):
        assert OLD_INSTALLATION not in [e["original_path"] for e in run.manifest["extracted_hives"]]
        assert OLD_INSTALLATION not in [hive["path"] for hive in run.manifest["hives_scanned"]]
        assert OLD_INSTALLATION not in run.open_fs.read_paths
        assert OLD_INSTALLATION not in run.opened[2].read_paths

    def test_each_partition_is_read_only_for_its_own_hives(self, run):
        assert sorted(run.open_fs.read_paths) == sorted(HIVES)
        assert sorted(run.opened[2].read_paths) == sorted([*HIVES, NTUSER_BOB])
        # Listed on partition 2 only: never read from the open partition
        assert NTUSER_BOB not in run.open_fs.read_paths
        assert set(run.opened) == {2}
        assert run.opened[2].closed is True

    def test_no_filesystem_is_searched(self, run):
        for fs in (run.open_fs, run.opened[2]):
            assert fs.scanned_patterns == []
            assert fs.walked_paths == []

    def test_extracted_files_rows_have_source_path_and_partition(self, run, evidence_db, evidence_id):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, sha256, md5, size_bytes, dest_filename, "
            "status, source_inode, run_id FROM extracted_files "
            "WHERE evidence_id = ? AND extractor_name = ?",
            (evidence_id, NAME),
        ).fetchall()

        assert sorted((row[1], row[0]) for row in rows) == sorted(
            [(index, path) for index in (1, 2) for path in HIVES] + [(2, NTUSER_BOB)]
        )
        for source_path, partition, sha256, md5, size, dest_filename, status, inode, run_id in rows:
            content = content_of(source_path, partition)
            assert sha256 == hashlib.sha256(content).hexdigest()
            assert md5 == hashlib.md5(content).hexdigest()
            assert size == len(content)
            assert dest_filename.startswith(f"p{partition}_")
            assert (run.output_dir / "hives" / dest_filename).read_bytes() == content
            assert status == "ok"
            assert inode is not None
            assert run_id == run.manifest["run_id"]

    def test_extracted_files_rows_have_the_path_of_the_copy_below_the_output_folder(
        self, run, evidence_db, evidence_id,
    ):
        rows = evidence_db.execute(
            "SELECT source_path, partition_index, dest_rel_path, dest_filename, sha256 "
            "FROM extracted_files WHERE evidence_id = ? AND extractor_name = ?",
            (evidence_id, NAME),
        ).fetchall()
        local_paths = {
            (entry["partition_index"], entry["original_path"]): entry["local_path"]
            for entry in run.manifest["extracted_hives"]
        }

        assert len(rows) == 13
        for source_path, partition, rel_path, filename, sha256 in rows:
            # The path the manifest gives for the copy; the file name is its last part
            assert rel_path == local_paths[(partition, source_path)]
            assert rel_path == f"hives/{filename}"
            assert rel_path.startswith(f"hives/p{partition}_")
            copy = run.output_dir / rel_path
            assert hashlib.sha256(copy.read_bytes()).hexdigest() == sha256
        # Every copy has its own row
        assert len({row[2] for row in rows}) == 13

    def test_run_log_names_the_partitions(self, run):
        texts = logged_texts(run.callbacks)

        assert "Found 13 registry hives on partition(s) 1, 2" in texts
        assert f"Found SYSTEM hive on partition 2: {SYSTEM}" in texts


class TestUnreadableSecondPartition:
    def test_run_is_partial_and_lists_the_skipped_hives(
        self, two_installations, monkeypatch, open_fs, extractor, output_dir, config, collector,
    ):
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        assert sorted(e["original_path"] for e in manifest["extracted_hives"]) == sorted(HIVES)
        assert {e["partition_index"] for e in manifest["extracted_hives"]} == {1}
        assert sorted(s["logical_path"] for s in manifest["skipped_files"]) == sorted([*HIVES, NTUSER_BOB])
        assert {s["partition_index"] for s in manifest["skipped_files"]} == {2}
        # Nothing of partition 2 is read from the open partition in its place
        assert sorted(open_fs.read_paths) == sorted(HIVES)
        assert finish_status(collector) == "partial"


class TestFailedCopy:
    def test_hive_that_cannot_be_copied(
        self, roots, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        put(roots[1], SYSTEM, content_of(SYSTEM, 1))
        add_to_file_list(evidence_db, evidence_id, SYSTEM, 1, inode="11")
        add_to_file_list(evidence_db, evidence_id, SOFTWARE, 1, inode="12")  # not on the partition

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "partial"
        failed, copied = sorted(manifest["extracted_hives"], key=lambda e: e["original_path"])
        assert copied["copy_status"] == "ok"
        assert failed["original_path"] == SOFTWARE
        assert failed["partition_index"] == 1
        assert failed["copy_status"] == "error" and failed["error_message"]
        assert "local_path" not in failed and "sha256" not in failed
        assert sorted(path.name for path in (output_dir / "hives").iterdir()) == [
            hive_output_name(SYSTEM, 1, "SYSTEM")
        ]
        assert collector.report_discovered.call_args.kwargs == {"hives": 1}
        assert collector.report_failed.call_args.kwargs == {"hives": 1}
        assert finish_status(collector) == "partial"

        rows = evidence_db.execute(
            "SELECT source_path, partition_index, status, error_message, sha256 "
            "FROM extracted_files WHERE extractor_name = ? ORDER BY source_path",
            (NAME,),
        ).fetchall()
        assert [tuple(row)[:3] for row in rows] == [(SOFTWARE, 1, "error"), (SYSTEM, 1, "ok")]
        assert rows[0][3] == failed["error_message"] and rows[0][4] is None
        paths = evidence_db.execute(
            "SELECT status, dest_rel_path, dest_filename FROM extracted_files "
            "WHERE extractor_name = ? ORDER BY source_path",
            (NAME,),
        ).fetchall()
        # The hive that was not copied has no path of a copy
        assert tuple(paths[0]) == ("error", "", "SOFTWARE")
        assert tuple(paths[1]) == ("ok", copied["local_path"], Path(copied["local_path"]).name)
        assert paths[1][1].startswith("hives/p1_SYSTEM_")


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("cancelled, status", [(True, "cancelled"), (False, "ok")])
def test_cancelled_run_is_recorded_and_not_reused(
    two_installations, opened, open_fs, extractor, output_dir, config, collector, cancelled, status,
):
    callbacks = mock_callbacks()
    if cancelled:
        callbacks.is_cancelled = cancel_after(2)  # partition 1, its first hive

    ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

    manifest = read_manifest(output_dir)
    assert ok is True
    assert manifest["status"] == status
    assert has_reusable_output(extractor, output_dir) is not cancelled
    assert finish_status(collector) == ("cancelled" if cancelled else "success")
    if cancelled:
        assert "Extraction cancelled by user" in manifest["notes"]
        assert len(manifest["extracted_hives"]) == 1
        assert len(list((output_dir / "hives").iterdir())) == 1
        assert opened == {}


def test_cancel_before_the_first_hive(
    two_installations, opened, open_fs, extractor, output_dir, config, collector,
):
    callbacks = mock_callbacks()
    callbacks.is_cancelled.return_value = True

    extractor.run_extraction(open_fs, output_dir, config, callbacks)

    manifest = read_manifest(output_dir)
    assert manifest["status"] == "cancelled"
    assert manifest["extracted_hives"] == []
    assert open_fs.read_paths == []
    assert has_reusable_output(extractor, output_dir) is False


# ---------------------------------------------------------------------------
# One partition: the same hives as before
# ---------------------------------------------------------------------------

WANTED = [
    "/Windows/System32/config/SYSTEM",
    "/Windows/System32/config/SOFTWARE",
    "/Windows/System32/config/SAM",
    "/Windows/System32/config/SECURITY",
    "/Users/alice/NTUSER.DAT",
    "/Users/Bob Smith/NTUSER.DAT",
    "/Users/alice/AppData/Local/Microsoft/Windows/UsrClass.dat",
    "/Users/Bob Smith/AppData/Local/Microsoft/Windows/UsrClass.dat",
    "/Documents and Settings/carol/NTUSER.DAT",
    "/Documents and Settings/carol/Local Settings/Application Data/Microsoft/Windows/UsrClass.dat",
]
WANTED_WINNT = [
    "/WINNT/system32/config/SYSTEM",
    "/WINNT/system32/config/SOFTWARE",
    "/WINNT/system32/config/SAM",
    "/WINNT/system32/config/SECURITY",
    "/Documents and Settings/Administrator/NTUSER.DAT",
    "/Documents and Settings/Administrator/Local Settings/Application Data/Microsoft/Windows/UsrClass.dat",
]
WANTED_OTHER_CASE = [
    "/WINDOWS/system32/CONFIG/SYSTEM",
    "/WINDOWS/system32/CONFIG/SOFTWARE",
    "/USERS/dave/NTUSER.DAT",
    "/users/erin/appdata/local/microsoft/windows/UsrClass.dat",
]
NOT_WANTED = [
    "/Windows/System32/config/DEFAULT",
    "/Windows/System32/config/SYSTEM.LOG1",
    "/Windows/System32/config/SOFTWARE.LOG2",
    "/Windows/System32/config/RegBack/SYSTEM",
    "/Windows/System32/config/systemprofile/NTUSER.DAT",
    "/Windows/ServiceProfiles/LocalService/NTUSER.DAT",
    "/Windows.old/Windows/System32/config/SYSTEM",
    "/Windows.old/Users/alice/NTUSER.DAT",
    "/Users/alice/NTUSER.DAT.LOG1",
    "/Users/alice/ntuser.ini",
    "/Users/alice/Desktop/NTUSER.DAT",
    "/Users/NTUSER.DAT",
    "/Users/alice/AppData/Local/Microsoft/Windows/UsrClass.dat.LOG1",
    "/Backup/Windows/System32/config/SAM",
    "/pagefile.sys",
]


class TestSinglePartition:
    @pytest.mark.parametrize("wanted", [WANTED, WANTED_WINNT, WANTED_OTHER_CASE], ids=["modern", "winnt", "other-case"])
    def test_same_hives_as_the_patterns_before_93(
        self, wanted, roots, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        for path in [*wanted, *NOT_WANTED]:
            put(roots[1], path, content_of(path, 1))
            add_to_file_list(evidence_db, evidence_id, path, 1)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        exported = sorted(e["original_path"] for e in manifest["extracted_hives"])
        assert ok is True and manifest["status"] == "ok"
        assert exported == sorted(wanted)
        # ... which is what the old patterns matched
        assert exported == sorted(path for path in [*wanted, *NOT_WANTED] if matched_before_93(path))
        assert {e["partition_index"] for e in manifest["extracted_hives"]} == {1}
        assert all(Path(e["local_path"]).name.startswith("p1_") for e in manifest["extracted_hives"])
        assert sorted(open_fs.read_paths) == sorted(wanted)

    def test_logical_hive_of_every_kind(
        self, roots, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        for path in [*WANTED, *WANTED_WINNT]:
            put(roots[1], path, content_of(path, 1))
            add_to_file_list(evidence_db, evidence_id, path, 1)

        extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        by_path = {e["original_path"]: e["logical_hive"] for e in read_manifest(output_dir)["extracted_hives"]}
        assert by_path["/Windows/System32/config/SYSTEM"] == "SYSTEM"
        assert by_path["/WINNT/system32/config/SOFTWARE"] == "SOFTWARE"
        assert by_path["/Windows/System32/config/SAM"] == "SAM"
        assert by_path["/WINNT/system32/config/SECURITY"] == "SECURITY"
        assert by_path["/Documents and Settings/carol/NTUSER.DAT"] == "NTUSER"
        assert by_path["/Users/alice/AppData/Local/Microsoft/Windows/UsrClass.dat"] == "USRCLASS"
        assert "UNKNOWN" not in by_path.values()

    def test_every_pattern_before_93_has_a_pattern_now(self):
        """The new patterns are the old ones without the character classes."""
        without_classes = [re.sub(r"\[(.).\]", r"\1", pattern) for pattern in PATTERNS_BEFORE_93]

        assert [p.lower() for p in STANDARD_HIVE_PATTERNS] == [p.lower() for p in without_classes]

    def test_directory_evidence(self, tmp_path, evidence_db, evidence_id, extractor, output_dir, config, collector):
        """Directory evidence is one filesystem; its file list rows have partition 0."""
        root = tmp_path / "mounted"
        for path in WANTED:
            put(root, path, content_of(path, 0))
            add_to_file_list(evidence_db, evidence_id, path, 0)

        ok = extractor.run_extraction(MountedFS(root), output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True and manifest["status"] == "ok"
        assert sorted(e["original_path"] for e in manifest["extracted_hives"]) == sorted(WANTED)
        assert {e["partition_index"] for e in manifest["extracted_hives"]} == {0}
        assert all(Path(e["local_path"]).name.startswith("p0_") for e in manifest["extracted_hives"])

    def test_no_hive_in_the_file_list(
        self, evidence_db, evidence_id, open_fs, extractor, output_dir, config, collector,
    ):
        add_to_file_list(evidence_db, evidence_id, "/Data/readme.txt", 1)

        ok = extractor.run_extraction(open_fs, output_dir, config, mock_callbacks())

        manifest = read_manifest(output_dir)
        assert ok is True
        assert manifest["status"] == "skipped"
        assert manifest["notes"] == ["No registry hives found in the file list"]
        assert manifest["extracted_hives"] == [] and manifest["hives_scanned"] == []
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert finish_status(collector) == "success"

    def test_cancel_while_the_file_list_was_searched_and_no_hive_found(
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
        assert manifest["extracted_hives"] == []
        assert has_reusable_output(extractor, output_dir) is False
        assert finish_status(collector) == "cancelled"

    def test_no_file_list_ends_with_error_and_searches_nothing(
        self, roots, open_fs, extractor, output_dir, config, collector,
    ):
        put(roots[1], SYSTEM, content_of(SYSTEM, 1))
        callbacks = mock_callbacks()

        ok = extractor.run_extraction(open_fs, output_dir, config, callbacks)

        manifest = read_manifest(output_dir)
        assert ok is False
        assert manifest["status"] == "error"
        assert callbacks.on_error.call_args.args[0] == "File list required"
        assert open_fs.scanned_patterns == [] and open_fs.read_paths == []
        assert not (output_dir / "hives").exists() or not list((output_dir / "hives").iterdir())
        assert has_reusable_output(extractor, output_dir) is False
        assert finish_status(collector) == "error"


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

SOFTWARE_TARGET = {"name": "software_test", "paths": ["**/Windows/System32/config/SOFTWARE"]}
NTUSER_TARGET = {"name": "ntuser_test", "paths": ["**/Users/*/NTUSER.DAT"]}


def finding_of(hive_path: Path, target: dict) -> list[RegistryFinding]:
    """One finding per hive; its value is the content of the copy that was parsed."""
    return [
        RegistryFinding(
            detector_id=target["name"],
            name="system:os_version",
            value="Windows 10 Pro",
            confidence="high",
            provenance="registry",
            hive=str(hive_path),
            path="Microsoft\\Windows NT\\CurrentVersion\\ProductName",
            extra_json=json.dumps({"parsed_copy": hive_path.read_bytes().decode()}),
        )
    ]


@pytest.fixture
def fake_rules(monkeypatch):
    """Two targets; a parser that reports which copy it was given."""
    parsed: list[Path] = []

    def fake_process_hive_file(hive_path: Path, target: dict, problems=None):
        parsed.append(hive_path)
        return finding_of(hive_path, target)

    monkeypatch.setattr(
        ingestion, "load_registry_rules",
        lambda: SimpleNamespace(targets=[SOFTWARE_TARGET, NTUSER_TARGET]),
    )
    monkeypatch.setattr(ingestion, "process_hive_file", fake_process_hive_file)
    return parsed


def indicator_rows(conn, evidence_id):
    return [
        tuple(row) for row in conn.execute(
            "SELECT partition_index, hive, name, value, run_id FROM os_indicators "
            "WHERE evidence_id = ? ORDER BY COALESCE(partition_index, -1), hive",
            (evidence_id,),
        )
    ]


def hive_entry(output_dir: Path, path: str, partition, content: bytes, **overrides) -> dict:
    """Manifest entry of a copied hive, as the extraction writes it; the copy is created."""
    logical = HIVES.get(path, "NTUSER")
    local_path = "hives/" + hive_output_name(path, partition, logical)
    target = output_dir / local_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
    entry = {
        "original_path": path,
        "partition_index": partition,
        "inode": 11,
        "filename": path.rsplit("/", 1)[-1],
        "logical_hive": logical,
        "copy_status": "ok",
        "local_path": local_path,
        "size": len(content),
        "md5": hashlib.md5(content).hexdigest(),
        "sha256": hashlib.sha256(content).hexdigest(),
    }
    entry.update(overrides)
    return entry


class TestIngestion:
    def ingest(self, manifest, evidence_db, evidence_id, output_dir, callbacks=None):
        return ingestion.run_registry_ingestion(
            manifest_data=manifest,
            evidence_conn=evidence_db,
            evidence_id=evidence_id,
            callbacks=callbacks or mock_callbacks(),
            output_dir=output_dir,
            config={"run_id": manifest["run_id"]},
        )

    def test_same_finding_on_two_partitions_gives_two_rows(
        self, fake_rules, evidence_db, evidence_id, output_dir,
    ):
        manifest = {
            "run_id": "run-1",
            "status": "ok",
            "extracted_hives": [
                hive_entry(output_dir, SOFTWARE, 1, b"software of partition 1"),
                hive_entry(output_dir, SOFTWARE, 2, b"software of partition 2"),
            ],
        }

        result = self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert result == {"inserted": 2, "errors": 0}
        assert indicator_rows(evidence_db, evidence_id) == [
            (1, SOFTWARE, "system:os_version", "Windows 10 Pro", "run-1"),
            (2, SOFTWARE, "system:os_version", "Windows 10 Pro", "run-1"),
        ]

    def test_each_row_has_the_partition_of_the_copy_it_was_parsed_from(
        self, fake_rules, evidence_db, evidence_id, output_dir,
    ):
        manifest = {
            "run_id": "run-1",
            "extracted_hives": [
                hive_entry(output_dir, SOFTWARE, 2, b"software of partition 2"),
                hive_entry(output_dir, NTUSER, 1, b"ntuser of partition 1"),
                hive_entry(output_dir, SOFTWARE, 1, b"software of partition 1"),
                hive_entry(output_dir, NTUSER, 3, b"ntuser of partition 3"),
            ],
        }

        self.ingest(manifest, evidence_db, evidence_id, output_dir)

        rows = evidence_db.execute(
            "SELECT partition_index, hive, extra_json FROM os_indicators ORDER BY partition_index, hive"
        ).fetchall()
        assert [(row[0], row[1], json.loads(row[2])["parsed_copy"]) for row in rows] == [
            (1, NTUSER, "ntuser of partition 1"),
            (1, SOFTWARE, "software of partition 1"),
            (2, SOFTWARE, "software of partition 2"),
            (3, NTUSER, "ntuser of partition 3"),
        ]

    def test_every_finding_of_a_hive_has_its_partition(
        self, monkeypatch, evidence_db, evidence_id, output_dir,
    ):
        def three_findings(hive_path, target, problems=None):
            return [
                RegistryFinding(
                    detector_id="t", name=f"browser:typed_url_{number}", value=f"https://{number}.example",
                    confidence="high", provenance="registry", hive=str(hive_path), path=f"url{number}",
                )
                for number in range(3)
            ]

        monkeypatch.setattr(ingestion, "load_registry_rules", lambda: SimpleNamespace(targets=[NTUSER_TARGET]))
        monkeypatch.setattr(ingestion, "process_hive_file", three_findings)
        manifest = {
            "run_id": "run-1",
            "extracted_hives": [
                hive_entry(output_dir, NTUSER, 1, b"one"),
                hive_entry(output_dir, NTUSER, 2, b"two"),
            ],
        }

        result = self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert result == {"inserted": 6, "errors": 0}
        rows = evidence_db.execute(
            "SELECT partition_index, COUNT(*) FROM os_indicators GROUP BY partition_index ORDER BY 1"
        ).fetchall()
        assert [tuple(row) for row in rows] == [(1, 3), (2, 3)]

    def test_partition_zero_is_stored_as_zero(self, fake_rules, evidence_db, evidence_id, output_dir):
        manifest = {"run_id": "run-1", "extracted_hives": [hive_entry(output_dir, SOFTWARE, 0, b"software")]}

        self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert [row[0] for row in indicator_rows(evidence_db, evidence_id)] == [0]

    def test_entry_that_was_not_copied_is_skipped(self, fake_rules, evidence_db, evidence_id, output_dir):
        failed = {
            "original_path": SOFTWARE,
            "partition_index": 2,
            "inode": 12,
            "filename": "SOFTWARE",
            "logical_hive": "SOFTWARE",
            "copy_status": "error",
            "error_message": "read error",
        }
        manifest = {
            "run_id": "run-1",
            "status": "partial",
            "extracted_hives": [failed, hive_entry(output_dir, SOFTWARE, 1, b"software of partition 1")],
        }

        result = self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert result == {"inserted": 1, "errors": 0}
        assert [row[0] for row in indicator_rows(evidence_db, evidence_id)] == [1]
        assert len(fake_rules) == 1
        summary = json.loads((output_dir / "ingestion_registry.json").read_text())
        assert summary["hives_processed"] == 1
        assert summary["errors"] == []

    def test_error_entry_is_skipped_even_with_a_file_of_an_earlier_run(
        self, fake_rules, evidence_db, evidence_id, output_dir,
    ):
        stale = hive_entry(
            output_dir, SOFTWARE, 2, b"copy of an earlier run",
            copy_status="error", error_message="read error",
        )
        manifest = {"run_id": "run-1", "extracted_hives": [stale]}

        result = self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert result == {"inserted": 0, "errors": 0}
        assert fake_rules == []
        assert indicator_rows(evidence_db, evidence_id) == []

    def test_manifest_from_before_the_change_gives_partition_null(
        self, fake_rules, evidence_db, evidence_id, output_dir,
    ):
        hives_dir = output_dir / "hives"
        hives_dir.mkdir(parents=True)
        (hives_dir / "SOFTWARE_0.hive").write_bytes(b"old software")
        (hives_dir / "NTUSER_1.hive").write_bytes(b"old ntuser")
        manifest = {
            "run_id": "20261101_1200_abcdef12",
            "timestamp": "2026-11-01T12:00:00+00:00",
            "extractor": "registry",
            "version": "0.50.0",
            "hives_scanned": ["Windows/System32/config/SOFTWARE", "Users/alice/NTUSER.DAT"],
            "extracted_hives": [
                {
                    "original_path": "Windows/System32/config/SOFTWARE",
                    "local_path": "hives/SOFTWARE_0.hive",
                    "filename": "SOFTWARE",
                    "logical_hive": "SOFTWARE",
                    "size": 12,
                },
                {
                    "original_path": "Users/alice/NTUSER.DAT",
                    "local_path": "hives/NTUSER_1.hive",
                    "filename": "NTUSER.DAT",
                    "logical_hive": "NTUSER",
                    "size": 10,
                },
            ],
        }

        result = self.ingest(manifest, evidence_db, evidence_id, output_dir)

        assert result == {"inserted": 2, "errors": 0}
        assert indicator_rows(evidence_db, evidence_id) == [
            (None, "Users/alice/NTUSER.DAT", "system:os_version", "Windows 10 Pro", "20261101_1200_abcdef12"),
            (None, "Windows/System32/config/SOFTWARE", "system:os_version", "Windows 10 Pro",
             "20261101_1200_abcdef12"),
        ]
        assert sorted(path.name for path in fake_rules) == ["NTUSER_1.hive", "SOFTWARE_0.hive"]

    def test_ingestion_of_a_new_run_replaces_the_rows_of_the_earlier_one(
        self, fake_rules, evidence_db, evidence_id, output_dir, extractor, config,
    ):
        """The frame of the ingestion deletes the extractor's earlier rows, of every run (#155)."""
        manifest = {
            "run_id": "run-1",
            "extracted_hives": [
                hive_entry(output_dir, SOFTWARE, 1, b"software of partition 1"),
                hive_entry(output_dir, SOFTWARE, 2, b"software of partition 2"),
            ],
        }
        results = []
        for run_id in ("run-1", "run-1", "run-2"):
            manifest["run_id"] = run_id
            (output_dir / "manifest.json").write_text(json.dumps(manifest))
            results.append(
                extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, mock_callbacks())
            )

        assert [result.status for result in results] == ["success"] * 3
        assert [row[0] for row in indicator_rows(evidence_db, evidence_id)] == [1, 2]
        assert {row[0] for row in evidence_db.execute("SELECT run_id FROM os_indicators")} == {"run-2"}

    def test_summary_names_the_partition_of_each_hive(self, fake_rules, evidence_db, evidence_id, output_dir):
        manifest = {
            "run_id": "run-1",
            "extracted_hives": [
                hive_entry(output_dir, SOFTWARE, 1, b"one"),
                hive_entry(output_dir, SOFTWARE, 2, b"two"),
            ],
        }

        self.ingest(manifest, evidence_db, evidence_id, output_dir)

        summary = json.loads((output_dir / "ingestion_registry.json").read_text())
        assert [(hive["original_path"], hive["partition_index"]) for hive in summary["processed_hives"]] == [
            (SOFTWARE, 1), (SOFTWARE, 2),
        ]

    def test_real_rules_match_paths_as_the_file_list_writes_them(
        self, monkeypatch, evidence_db, evidence_id, output_dir,
    ):
        """The file list writes ``/Windows/...``; the search before #93 gave ``Windows/...``."""
        parsed = []

        def fake_process_hive_file(hive_path, target, problems=None):
            parsed.append((hive_path.name, target["name"]))
            return []

        monkeypatch.setattr(ingestion, "process_hive_file", fake_process_hive_file)
        paths = [SYSTEM, SOFTWARE, SAM, NTUSER, "/WINDOWS/system32/config/SOFTWARE"]
        manifest = {
            "run_id": "run-1",
            "extracted_hives": [hive_entry(output_dir, path, 2, b"hive") for path in paths],
        }

        self.ingest(manifest, evidence_db, evidence_id, output_dir)

        # Every hive is matched by at least one target of the real rules
        parsed_copies = {name for name, _target in parsed}
        assert parsed_copies == {Path(entry["local_path"]).name for entry in manifest["extracted_hives"]}


class TestExtractionThenIngestion:
    def test_rows_have_the_partition_of_the_hive_they_come_from(
        self, two_installations, opened, open_fs, extractor, output_dir, config, collector,
        fake_rules, evidence_db, evidence_id,
    ):
        assert extractor.run_extraction(open_fs, output_dir, config, mock_callbacks()) is True
        callbacks = mock_callbacks()

        result = extractor.run_ingestion(output_dir, evidence_db, evidence_id, config, callbacks)

        assert result.status == "success"
        rows = evidence_db.execute(
            "SELECT partition_index, hive, extra_json FROM os_indicators ORDER BY partition_index, hive"
        ).fetchall()
        # SOFTWARE and NTUSER.DAT of both partitions, and bob's NTUSER.DAT on partition 2
        assert [(row[0], row[1]) for row in rows] == [
            (1, NTUSER), (1, SOFTWARE),
            (2, NTUSER), (2, NTUSER_BOB), (2, SOFTWARE),
        ]
        for partition, hive, extra_json in rows:
            assert json.loads(extra_json)["parsed_copy"] == content_of(hive, partition).decode()
        callbacks.on_error.assert_not_called()
