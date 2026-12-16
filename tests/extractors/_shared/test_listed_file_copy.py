"""``copy_listed_files`` and ``safe_name`` (issue #93).

One copy loop for Registry Reader, DPAPI Decrypt and macOS Plist Reader. Two
directories stand for partitions 1 and 2 of an EWF image; partition 1 is the
open one.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from extractors._shared.file_list_discovery import NO_EWF_PATHS_REASON
from extractors._shared import listed_file_copy
from extractors._shared.listed_file_copy import (
    copy_listed_files,
    remove_partial_output,
    safe_name,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

HIVE = "/Windows/System32/config/SYSTEM"
NTUSER = "/Users/alice/NTUSER.DAT"


def cancel_after(calls: int) -> Mock:
    """is_cancelled() that answers True from call ``calls + 1`` on."""
    counter = {"n": 0}

    def is_cancelled():
        counter["n"] += 1
        return counter["n"] > calls

    return Mock(side_effect=is_cancelled)


def put(root: Path, path: str, content: bytes) -> None:
    """Create a file of a partition; ``path`` is written as the file list has it."""
    write_file(root, path.lstrip("/"), content)


def listed(path: str, partition, local: str, **extra) -> dict:
    return {"logical_path": path, "partition_index": partition, "local_filename": local, **extra}


def new_manifest() -> dict:
    return {"status": "ok", "notes": []}


def files_below(folder: Path) -> list[str]:
    return sorted(
        path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file()
    )


@pytest.fixture
def roots(tmp_path):
    return make_partition_roots(tmp_path)


@pytest.fixture
def opened(monkeypatch, roots):
    """Partitions opened from the EWF paths: index -> filesystem."""
    return patch_open_ewf_partition(monkeypatch, roots)


@pytest.fixture
def open_fs(roots):
    """The open evidence filesystem: partition 1."""
    return PartitionFS(roots[1], 1, EWF_PATHS)


@pytest.fixture
def output_dir(tmp_path):
    path = tmp_path / "case" / "output"
    path.mkdir(parents=True)
    return path


# ---------------------------------------------------------------------------
# Every file from its partition
# ---------------------------------------------------------------------------

class TestCopy:
    def test_same_path_is_read_from_each_partition(self, roots, opened, open_fs, output_dir):
        put(roots[1], HIVE, b"hive of partition 1")
        put(roots[2], HIVE, b"hive of partition 2")
        manifest = new_manifest()

        entries, cancelled = copy_listed_files(
            open_fs,
            [listed(HIVE, 2, "hives/p2_SYSTEM"), listed(HIVE, 1, "hives/p1_SYSTEM")],
            output_dir, manifest, mock_callbacks(), artifact="registry hive",
        )

        assert cancelled is False
        assert (output_dir / "hives/p1_SYSTEM").read_bytes() == b"hive of partition 1"
        assert (output_dir / "hives/p2_SYSTEM").read_bytes() == b"hive of partition 2"
        assert [(e["partition_index"], e["copy_status"], e["sha256"]) for e in entries] == [
            (1, "ok", hashlib.sha256(b"hive of partition 1").hexdigest()),
            (2, "ok", hashlib.sha256(b"hive of partition 2").hexdigest()),
        ]
        # Partition 1 is read from the open filesystem, partition 2 from its own
        assert open_fs.read_paths == [HIVE]
        assert set(opened) == {2}
        assert opened[2].read_paths == [HIVE]
        assert manifest == new_manifest()

    def test_file_of_another_partition_is_never_read_from_the_open_one(
        self, roots, opened, open_fs, output_dir,
    ):
        # The path exists on both partitions; the file list gives it for partition 2
        put(roots[1], NTUSER, b"wrong partition")
        put(roots[2], NTUSER, b"right partition")

        entries, _ = copy_listed_files(
            open_fs, [listed(NTUSER, 2, "hives/p2_NTUSER")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert open_fs.read_paths == []
        assert opened[2].read_paths == [NTUSER]
        assert (output_dir / "hives/p2_NTUSER").read_bytes() == b"right partition"
        assert entries[0]["sha256"] == hashlib.sha256(b"right partition").hexdigest()

    def test_opened_partition_is_closed_and_the_open_one_is_not(self, roots, opened, open_fs, output_dir):
        put(roots[1], HIVE, b"one")
        put(roots[2], HIVE, b"two")

        copy_listed_files(
            open_fs, [listed(HIVE, 1, "a"), listed(HIVE, 2, "b")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert opened[2].closed is True
        assert open_fs.closed is False

    def test_partition_is_opened_once_for_all_its_files(self, roots, monkeypatch, open_fs, output_dir):
        opens = []

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            opens.append(partition_index)
            return PartitionFS(roots[partition_index], partition_index, ewf_paths)

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        for name in ("a", "b", "c"):
            put(roots[2], f"Data/{name}", name.encode())

        entries, _ = copy_listed_files(
            open_fs,
            [listed(f"/Data/{name}", 2, f"out/{name}") for name in ("a", "b", "c")],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert opens == [2]
        assert [entry["copy_status"] for entry in entries] == ["ok", "ok", "ok"]

    def test_size_and_hashes_of_the_copy(self, roots, open_fs, output_dir):
        content = bytes(range(256)) * 1000  # 256 000 bytes: several read chunks
        put(roots[1], HIVE, content)

        [entry], _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/SYSTEM")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "ok"
        assert entry["size_bytes"] == 256_000
        assert entry["md5"] == hashlib.md5(content).hexdigest()
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        assert (output_dir / "hives/SYSTEM").read_bytes() == content
        assert "error" not in entry and "error_message" not in entry

    def test_empty_file(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"")

        [entry], _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/SYSTEM")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "ok"
        assert entry["size_bytes"] == 0
        assert entry["sha256"] == hashlib.sha256(b"").hexdigest()
        assert (output_dir / "hives/SYSTEM").read_bytes() == b""

    def test_other_keys_are_kept_and_the_input_is_not_changed(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"hive")
        file_info = listed(HIVE, 1, "hives/SYSTEM", inode=4711, logical_hive="SYSTEM", kind="hive")
        before = dict(file_info)

        [entry], _ = copy_listed_files(
            open_fs, [file_info], output_dir, new_manifest(), mock_callbacks(),
        )

        assert file_info == before
        assert {key: entry[key] for key in before} == before
        assert set(entry) == set(before) | {"copy_status", "size_bytes", "md5", "sha256", "read_by"}

    def test_row_of_the_file_reaches_the_read(self, roots, opened, open_fs, output_dir):
        """The keys of ``listed_row`` are handed to the listed read, on the
        partition of the row; ``inode`` is never taken for the address (#227)."""
        put(roots[1], HIVE, b"hive 1")
        put(roots[2], HIVE, b"hive of 2")
        put(roots[2], NTUSER, b"ntuser")

        entries, _ = copy_listed_files(
            open_fs,
            [
                listed(HIVE, 1, "p1/SYSTEM", listed_address=4711, listed_size=6),
                listed(HIVE, 2, "p2/SYSTEM", listed_address=64, listed_size=9, inode=64),
                listed(NTUSER, 2, "p2/NTUSER.DAT", inode=65, size_bytes=6),
            ],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert open_fs.listed_reads == [(HIVE, 4711, 6)]
        assert opened[2].listed_reads == [(HIVE, 64, 9), (NTUSER, None, None)]
        # A folder stands for the partitions here, and it reads by path
        assert [entry["read_by"] for entry in entries] == ["path", "path", "path"]

    def test_entry_says_how_the_file_was_read_and_how_it_was_stored(self, roots, output_dir):
        from core.evidence_fs import READ_BY_METADATA_ADDRESS, ListedChunks

        class ProvingFS(PartitionFS):
            """A partition that reads by address, and whose file was stored compressed."""

            def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
                def read(chunks):
                    chunks.stored_as = "wof_xpress4k"
                    yield b"decompressed"

                return READ_BY_METADATA_ADDRESS, ListedChunks(read)

        [entry], _ = copy_listed_files(
            ProvingFS(roots[1], 1, EWF_PATHS),
            [listed(HIVE, 1, "hives/SYSTEM", listed_address=4711, listed_size=12)],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert (entry["read_by"], entry["stored_as"]) == ("metadata_address", "wof_xpress4k")
        assert entry["sha256"] == hashlib.sha256(b"decompressed").hexdigest()
        assert (output_dir / "hives/SYSTEM").read_bytes() == b"decompressed"

    def test_folders_of_the_destination_are_created(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"hive")

        copy_listed_files(
            open_fs, [listed(HIVE, 1, "p1/master_keys/alice/S-1-5-21/key")],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert files_below(output_dir) == ["p1/master_keys/alice/S-1-5-21/key"]

    def test_entries_are_ordered_by_partition_then_input_order(self, roots, opened, open_fs, output_dir):
        for index in (1, 2):
            for name in ("a", "b", "c", "d"):
                put(roots[index], f"Data/{name}", f"{name}{index}".encode())
        files = [
            listed("/Data/d", 2, "p2/d"),
            listed("/Data/b", 1, "p1/b"),
            listed("/Data/a", 2, "p2/a"),
            listed("/Data/c", None, "none/c"),
            listed("/Data/a", 1, "p1/a"),
        ]

        entries, _ = copy_listed_files(open_fs, files, output_dir, new_manifest(), mock_callbacks())

        assert [entry["local_filename"] for entry in entries] == [
            "p1/b", "p1/a", "p2/d", "p2/a", "none/c",
        ]
        # No partition number: a file of the open filesystem
        assert (output_dir / "none/c").read_bytes() == b"c1"

    def test_no_files(self, open_fs, output_dir):
        manifest = new_manifest()

        assert copy_listed_files(open_fs, [], output_dir, manifest, mock_callbacks()) == ([], False)
        assert manifest == new_manifest()

    def test_progress_counts_the_files(self, roots, opened, open_fs, output_dir):
        put(roots[1], HIVE, b"one")
        put(roots[2], HIVE, b"two")
        put(roots[2], NTUSER, b"three")
        callbacks = mock_callbacks()

        copy_listed_files(
            open_fs,
            [listed(HIVE, 1, "a"), listed(HIVE, 2, "b"), listed(NTUSER, 2, "c")],
            output_dir, new_manifest(), callbacks, artifact="registry hive",
        )

        calls = [call.args for call in callbacks.on_progress.call_args_list]
        assert [(done, total) for done, total, _text in calls] == [(1, 3), (2, 3), (3, 3)]
        assert calls[0][2] == "Copying registry hive 1/3 (partition 1)"
        assert calls[2][2] == "Copying registry hive 3/3 (partition 2)"

    def test_directory_evidence_reads_rows_without_a_partition_number(self, tmp_path, output_dir):
        root = tmp_path / "mounted"
        put(root, HIVE, b"mounted hive")
        put(root, NTUSER, b"mounted ntuser")
        fs = MountedFS(root)
        manifest = new_manifest()

        entries, cancelled = copy_listed_files(
            fs, [listed(HIVE, 0, "p0/SYSTEM"), listed(NTUSER, -1, "p-1/NTUSER")],
            output_dir, manifest, mock_callbacks(),
        )

        assert cancelled is False
        assert sorted(entry["copy_status"] for entry in entries) == ["ok", "ok"]
        assert (output_dir / "p0/SYSTEM").read_bytes() == b"mounted hive"
        assert (output_dir / "p-1/NTUSER").read_bytes() == b"mounted ntuser"
        assert manifest == new_manifest()

    def test_open_partition_is_not_the_first_one(self, roots, opened, output_dir):
        """Partition 2 is open: its files are read from it, those of partition 1 from partition 1."""
        open_fs = PartitionFS(roots[2], 2, EWF_PATHS)
        put(roots[1], HIVE, b"hive of partition 1")
        put(roots[2], HIVE, b"hive of partition 2")

        entries, _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, "p1/SYSTEM"), listed(HIVE, 2, "p2/SYSTEM")],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert [(e["partition_index"], e["copy_status"]) for e in entries] == [(1, "ok"), (2, "ok")]
        assert (output_dir / "p1/SYSTEM").read_bytes() == b"hive of partition 1"
        assert (output_dir / "p2/SYSTEM").read_bytes() == b"hive of partition 2"
        assert set(opened) == {1} and opened[1].read_paths == [HIVE] and opened[1].closed is True
        assert open_fs.read_paths == [HIVE]


# ---------------------------------------------------------------------------
# A file that cannot be copied
# ---------------------------------------------------------------------------

def _broken_chunks(first_chunk: bytes):
    """The chunks of a file whose second read fails."""
    yield first_chunk
    raise OSError("read error at sector 4711")


class BrokenReadFS(PartitionFS):
    """Partition on which ``broken.bin`` cannot be read to its end."""

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        if path.endswith("broken.bin"):
            self.read_paths.append(path)
            return _broken_chunks(b"first chunk")
        return super().open_for_stream(path, chunk_size)


class TestFailedCopy:
    def test_missing_file_gives_an_error_entry_and_partial(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"hive")
        manifest = new_manifest()
        callbacks = mock_callbacks()

        entries, cancelled = copy_listed_files(
            open_fs,
            [listed(NTUSER, 1, "hives/NTUSER", inode=7), listed(HIVE, 1, "hives/SYSTEM")],
            output_dir, manifest, callbacks,
        )

        assert cancelled is False
        failed, copied = entries
        assert failed["copy_status"] == "error"
        assert failed["logical_path"] == NTUSER and failed["inode"] == 7
        assert failed["error_message"] and failed["error"] == failed["error_message"]
        assert not {"size_bytes", "md5", "sha256"} & set(failed)
        # The other file is still copied, and no file is left for the failed one
        assert copied["copy_status"] == "ok"
        assert files_below(output_dir) == ["hives/SYSTEM"]

        assert manifest["status"] == "partial"
        [note] = manifest["notes"]
        assert note.startswith(f"Failed to copy {NTUSER} (partition 1): ")
        assert failed["error_message"] in note
        warnings = [call.args[0] for call in callbacks.on_log.call_args_list if "warning" in call.args]
        assert len(warnings) == 1 and warnings[0].startswith(f"Failed to copy {NTUSER} (partition 1)")

    def test_read_error_leaves_no_partial_copy(self, roots, output_dir):
        fs = BrokenReadFS(roots[1], 1, EWF_PATHS)
        put(roots[1], "Data/broken.bin", b"never read")
        manifest = new_manifest()

        [entry], _ = copy_listed_files(
            fs, [listed("/Data/broken.bin", 1, "out/broken.bin")], output_dir, manifest, mock_callbacks(),
        )

        assert fs.read_paths == ["/Data/broken.bin"]
        assert entry["copy_status"] == "error"
        assert "read error at sector 4711" in entry["error_message"]
        assert files_below(output_dir) == []
        assert manifest["status"] == "partial"

    def test_read_error_on_another_partition(self, roots, monkeypatch, open_fs, output_dir):
        opened = patch_open_ewf_partition(monkeypatch, roots, fs_class=BrokenReadFS)
        put(roots[2], "Data/broken.bin", b"never read")
        put(roots[2], "Data/good.bin", b"good")
        manifest = new_manifest()

        entries, _ = copy_listed_files(
            open_fs,
            [listed("/Data/broken.bin", 2, "p2/broken.bin"), listed("/Data/good.bin", 2, "p2/good.bin")],
            output_dir, manifest, mock_callbacks(),
        )

        assert [entry["copy_status"] for entry in entries] == ["error", "ok"]
        assert files_below(output_dir) == ["p2/good.bin"]
        assert manifest["notes"] == [
            "Failed to copy /Data/broken.bin (partition 2): read error at sector 4711"
        ]
        assert opened[2].closed is True

    def test_copy_of_an_earlier_run_is_removed_when_the_copy_fails(self, roots, open_fs, output_dir):
        # The output folder is used again; the hive cannot be read this time
        stale = output_dir / "hives" / "NTUSER"
        stale.parent.mkdir(parents=True)
        stale.write_bytes(b"copy of an earlier run")

        [entry], _ = copy_listed_files(
            open_fs, [listed(NTUSER, 1, "hives/NTUSER")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "error"
        assert files_below(output_dir) == []

    def test_destination_name_the_workspace_cannot_hold_is_an_error_entry(self, roots, open_fs, output_dir):
        """A name of 200 two-byte characters is allowed in the evidence, not in the workspace."""
        put(roots[1], HIVE, b"hive")
        put(roots[1], NTUSER, b"ntuser")
        manifest = new_manifest()

        entries, cancelled = copy_listed_files(
            open_fs,
            [listed(HIVE, 1, "plists/p1/" + "ü" * 200 + "/Info.plist"), listed(NTUSER, 1, "p1/NTUSER")],
            output_dir, manifest, mock_callbacks(),
        )

        assert cancelled is False
        assert [entry["copy_status"] for entry in entries] == ["error", "ok"]
        assert entries[0]["error_message"]
        assert manifest["status"] == "partial"
        assert files_below(output_dir) == ["p1/NTUSER"]

    def test_status_that_is_not_ok_is_kept(self, open_fs, output_dir):
        manifest = {"status": "cancelled", "notes": []}

        copy_listed_files(
            open_fs, [listed(NTUSER, 1, "hives/NTUSER")], output_dir, manifest, mock_callbacks(),
        )

        assert manifest["status"] == "cancelled"
        assert len(manifest["notes"]) == 1

    def test_file_info_without_a_destination_is_an_error_entry(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"hive")
        manifest = new_manifest()

        [entry], _ = copy_listed_files(
            open_fs, [{"logical_path": HIVE, "partition_index": 1}], output_dir, manifest, mock_callbacks(),
        )

        assert entry["copy_status"] == "error"
        assert manifest["status"] == "partial"
        assert open_fs.read_paths == []
        assert files_below(output_dir) == []


# ---------------------------------------------------------------------------
# A partition that cannot be read
# ---------------------------------------------------------------------------

class TestUnreadablePartition:
    def test_partition_that_cannot_be_opened_is_skipped(self, roots, monkeypatch, open_fs, output_dir):
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        for index in (1, 2):
            put(roots[index], HIVE, f"hive {index}".encode())
            put(roots[index], NTUSER, f"ntuser {index}".encode())
        manifest = new_manifest()
        callbacks = mock_callbacks()

        entries, cancelled = copy_listed_files(
            open_fs,
            [
                listed(HIVE, 2, "p2/SYSTEM"), listed(NTUSER, 2, "p2/NTUSER"),
                listed(HIVE, 1, "p1/SYSTEM"),
            ],
            output_dir, manifest, callbacks, artifact="registry hive",
        )

        reason = "the partition could not be opened (RuntimeError: Cannot open filesystem of partition 2)"
        assert cancelled is False
        # The files of partition 2 have no entry; they are under skipped_files
        assert [(e["partition_index"], e["copy_status"]) for e in entries] == [(1, "ok")]
        assert manifest["skipped_files"] == [
            {"logical_path": HIVE, "partition_index": 2, "reason": reason},
            {"logical_path": NTUSER, "partition_index": 2, "reason": reason},
        ]
        assert manifest["notes"] == [f"Skipped 2 registry hive(s) on partition 2: {reason}"]
        assert manifest["status"] == "partial"
        # Nothing of partition 2 is read from the open partition in its place
        assert open_fs.read_paths == [HIVE]
        assert files_below(output_dir) == ["p1/SYSTEM"]

    def test_partition_that_opens_as_another_one_is_skipped(self, roots, monkeypatch, open_fs, output_dir):
        handed_out = []

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            # PyEwfTskFS falls back to the filesystem at offset 0
            fs = PartitionFS(roots[1], 0, ewf_paths)
            handed_out.append(fs)
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        put(roots[1], HIVE, b"hive 1")
        manifest = new_manifest()

        entries, _ = copy_listed_files(
            open_fs, [listed(HIVE, 2, "p2/SYSTEM")], output_dir, manifest, mock_callbacks(),
        )

        assert entries == []
        assert manifest["status"] == "partial"
        assert [skipped["logical_path"] for skipped in manifest["skipped_files"]] == [HIVE]
        assert handed_out[0].read_paths == [] and handed_out[0].closed is True
        assert files_below(output_dir) == []

    def test_directory_evidence_has_no_other_partition(self, tmp_path, output_dir):
        root = tmp_path / "mounted"
        put(root, HIVE, b"mounted hive")
        fs = MountedFS(root)
        manifest = new_manifest()

        entries, _ = copy_listed_files(
            fs, [listed(HIVE, 2, "p2/SYSTEM"), listed(HIVE, 0, "p0/SYSTEM")],
            output_dir, manifest, mock_callbacks(),
        )

        assert [(e["partition_index"], e["copy_status"]) for e in entries] == [(0, "ok")]
        assert manifest["skipped_files"] == [
            {"logical_path": HIVE, "partition_index": 2, "reason": NO_EWF_PATHS_REASON},
        ]
        assert manifest["status"] == "partial"
        assert files_below(output_dir) == ["p0/SYSTEM"]

    def test_skipped_files_count_for_the_progress_of_later_files(
        self, roots, monkeypatch, open_fs, output_dir,
    ):
        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            if partition_index == 2:
                raise RuntimeError("unreadable")
            return PartitionFS(roots[partition_index], partition_index, ewf_paths)

        roots[3] = roots[1].parent / "partition3"
        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        put(roots[3], HIVE, b"hive 3")
        callbacks = mock_callbacks()

        entries, _ = copy_listed_files(
            open_fs,
            [listed(HIVE, 2, "p2/a"), listed(NTUSER, 2, "p2/b"), listed(HIVE, 3, "p3/a")],
            output_dir, new_manifest(), callbacks,
        )

        assert [(e["partition_index"], e["copy_status"]) for e in entries] == [(3, "ok")]
        assert [call.args[:2] for call in callbacks.on_progress.call_args_list] == [(3, 3)]


# ---------------------------------------------------------------------------
# Where a copy may go
# ---------------------------------------------------------------------------

class TestDestination:
    @pytest.mark.parametrize("local_filename", [
        "../outside.bin",
        "hives/../../outside.bin",
        "../../outside.bin",
        "../output_sibling/outside.bin",
        "",
        ".",
        "hives/..",
    ])
    def test_destination_outside_the_output_folder_is_refused(
        self, roots, open_fs, output_dir, tmp_path, local_filename,
    ):
        put(roots[1], HIVE, b"hive")
        manifest = new_manifest()
        before = files_below(tmp_path)

        [entry], cancelled = copy_listed_files(
            open_fs, [listed(HIVE, 1, local_filename)], output_dir, manifest, mock_callbacks(),
        )

        assert cancelled is False
        assert entry["copy_status"] == "error"
        assert "outside the output folder" in entry["error_message"]
        assert manifest["status"] == "partial"
        assert files_below(tmp_path) == before  # nothing was written anywhere
        assert open_fs.read_paths == []  # the file was not even read

    def test_absolute_destination_is_refused(self, roots, open_fs, output_dir, tmp_path):
        put(roots[1], HIVE, b"hive")
        target = tmp_path / "elsewhere" / "outside.bin"

        [entry], _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, str(target))], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "error"
        assert "outside the output folder" in entry["error_message"]
        assert not target.exists() and not target.parent.exists()

    def test_destination_through_a_link_out_of_the_output_folder_is_refused(
        self, roots, open_fs, output_dir, tmp_path,
    ):
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        os.symlink(elsewhere, output_dir / "link")
        put(roots[1], HIVE, b"hive")

        [entry], _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, "link/outside.bin")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "error"
        assert list(elsewhere.iterdir()) == []

    def test_destination_inside_the_output_folder_with_dots_is_accepted(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"hive")

        [entry], _ = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/../hives/SYSTEM")], output_dir, new_manifest(), mock_callbacks(),
        )

        assert entry["copy_status"] == "ok"
        assert files_below(output_dir) == ["hives/SYSTEM"]

    def test_second_file_with_the_same_destination_is_refused(self, roots, open_fs, output_dir):
        put(roots[1], HIVE, b"first")
        put(roots[1], NTUSER, b"second")
        manifest = new_manifest()

        first, second = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/copy.hive"), listed(NTUSER, 1, "hives/copy.hive")],
            output_dir, manifest, mock_callbacks(),
        )[0]

        assert first["copy_status"] == "ok"
        assert second["copy_status"] == "error"
        assert "already used" in second["error_message"] and HIVE in second["error_message"]
        # The copy of the first file is not replaced and not removed
        assert (output_dir / "hives/copy.hive").read_bytes() == b"first"
        assert open_fs.read_paths == [HIVE]
        assert manifest["status"] == "partial"

    @pytest.mark.parametrize("second_name", ["hives/COPY.HIVE", "HIVES/copy.hive", "hives/./Copy.Hive"])
    def test_destinations_are_compared_without_case(self, roots, open_fs, output_dir, second_name):
        put(roots[1], HIVE, b"first")
        put(roots[1], NTUSER, b"second")

        first, second = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/copy.hive"), listed(NTUSER, 1, second_name)],
            output_dir, new_manifest(), mock_callbacks(),
        )[0]

        assert (first["copy_status"], second["copy_status"]) == ("ok", "error")
        assert "already used" in second["error_message"]
        assert files_below(output_dir) == ["hives/copy.hive"]
        assert (output_dir / "hives/copy.hive").read_bytes() == b"first"

    def test_destination_of_a_file_that_was_not_found_is_free_again(self, roots, open_fs, output_dir):
        """The first file cannot be read: nothing is at its destination, so the second gets it."""
        put(roots[1], NTUSER, b"second")
        manifest = new_manifest()

        first, second = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/copy.hive"), listed(NTUSER, 1, "hives/copy.hive")],
            output_dir, manifest, mock_callbacks(),
        )[0]

        assert first["copy_status"] == "error"
        assert second["copy_status"] == "ok"
        assert "error_message" not in second
        assert second["sha256"] == hashlib.sha256(b"second").hexdigest()
        assert files_below(output_dir) == ["hives/copy.hive"]
        assert (output_dir / "hives/copy.hive").read_bytes() == b"second"
        # The run is still partial, with one note for the first file
        assert manifest["status"] == "partial"
        assert manifest["notes"] == [f"Failed to copy {HIVE} (partition 1): {first['error_message']}"]

    def test_destination_of_a_copy_that_broke_off_is_free_again(self, roots, output_dir):
        fs = BrokenReadFS(roots[1], 1, EWF_PATHS)
        put(roots[1], "Data/broken.bin", b"never read to its end")
        put(roots[1], "Data/good.bin", b"good")

        first, second = copy_listed_files(
            fs, [listed("/Data/broken.bin", 1, "out/copy.bin"), listed("/Data/good.bin", 1, "out/copy.bin")],
            output_dir, new_manifest(), mock_callbacks(),
        )[0]

        assert (first["copy_status"], second["copy_status"]) == ("error", "ok")
        assert files_below(output_dir) == ["out/copy.bin"]
        assert (output_dir / "out/copy.bin").read_bytes() == b"good"

    def test_destination_is_free_again_also_in_another_case_and_on_another_partition(
        self, roots, opened, open_fs, output_dir,
    ):
        put(roots[2], HIVE, b"hive of partition 2")

        first, second = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/SYSTEM"), listed(HIVE, 2, "HIVES/system")],
            output_dir, new_manifest(), mock_callbacks(),
        )[0]

        assert (first["copy_status"], second["copy_status"]) == ("error", "ok")
        assert [path.lower() for path in files_below(output_dir)] == ["hives/system"]
        assert (output_dir / "HIVES/system").read_bytes() == b"hive of partition 2"

    def test_destination_is_taken_again_after_the_copy_that_followed_a_failed_one(
        self, roots, open_fs, output_dir,
    ):
        put(roots[1], NTUSER, b"second")
        put(roots[1], "Data/third.bin", b"third")

        first, second, third = copy_listed_files(
            open_fs,
            [
                listed(HIVE, 1, "hives/copy.hive"),            # not on the partition
                listed(NTUSER, 1, "hives/copy.hive"),
                listed("/Data/third.bin", 1, "hives/copy.hive"),
            ],
            output_dir, new_manifest(), mock_callbacks(),
        )[0]

        assert [e["copy_status"] for e in (first, second, third)] == ["error", "ok", "error"]
        assert "already used" in third["error_message"] and NTUSER in third["error_message"]
        assert (output_dir / "hives/copy.hive").read_bytes() == b"second"
        assert "/Data/third.bin" not in open_fs.read_paths

    def test_refused_file_does_not_free_the_destination_of_the_copy(self, roots, open_fs, output_dir):
        """The second file is refused; that must not open the destination for a third."""
        put(roots[1], HIVE, b"first")
        put(roots[1], NTUSER, b"second")
        put(roots[1], "Data/third.bin", b"third")

        entries, _ = copy_listed_files(
            open_fs,
            [
                listed(HIVE, 1, "hives/copy.hive"),
                listed(NTUSER, 1, "hives/copy.hive"),
                listed("/Data/third.bin", 1, "hives/COPY.hive"),
            ],
            output_dir, new_manifest(), mock_callbacks(),
        )

        assert [entry["copy_status"] for entry in entries] == ["ok", "error", "error"]
        assert all(HIVE in entry["error_message"] for entry in entries[1:])
        assert files_below(output_dir) == ["hives/copy.hive"]
        assert (output_dir / "hives/copy.hive").read_bytes() == b"first"
        assert open_fs.read_paths == [HIVE]

    def test_same_destination_from_two_partitions_is_refused(self, roots, opened, open_fs, output_dir):
        put(roots[1], HIVE, b"hive 1")
        put(roots[2], HIVE, b"hive 2")

        first, second = copy_listed_files(
            open_fs, [listed(HIVE, 1, "hives/SYSTEM"), listed(HIVE, 2, "hives/SYSTEM")],
            output_dir, new_manifest(), mock_callbacks(),
        )[0]

        assert (first["copy_status"], second["copy_status"]) == ("ok", "error")
        assert (output_dir / "hives/SYSTEM").read_bytes() == b"hive 1"
        assert opened[2].read_paths == []


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------

class TestCancel:
    @pytest.fixture
    def two_partitions(self, roots):
        for index in (1, 2):
            put(roots[index], HIVE, f"hive {index}".encode())
            put(roots[index], NTUSER, f"ntuser {index}".encode())
        return [
            listed(HIVE, 1, "p1/SYSTEM"), listed(NTUSER, 1, "p1/NTUSER"),
            listed(HIVE, 2, "p2/SYSTEM"), listed(NTUSER, 2, "p2/NTUSER"),
        ]

    def test_cancel_before_the_first_file(self, two_partitions, opened, open_fs, output_dir):
        callbacks = mock_callbacks()
        callbacks.is_cancelled.return_value = True
        manifest = new_manifest()

        entries, cancelled = copy_listed_files(open_fs, two_partitions, output_dir, manifest, callbacks)

        assert (entries, cancelled) == ([], True)
        assert open_fs.read_paths == [] and opened == {}
        assert files_below(output_dir) == []
        # The caller sets the status of a cancelled run
        assert manifest == new_manifest()

    def test_cancel_after_the_first_file(self, two_partitions, opened, open_fs, output_dir):
        callbacks = mock_callbacks()
        callbacks.is_cancelled = cancel_after(2)  # partition 1, first file

        entries, cancelled = copy_listed_files(open_fs, two_partitions, output_dir, new_manifest(), callbacks)

        assert cancelled is True
        assert [entry["local_filename"] for entry in entries] == ["p1/SYSTEM"]
        assert files_below(output_dir) == ["p1/SYSTEM"]
        assert opened == {}

    def test_cancel_between_two_partitions(self, two_partitions, opened, open_fs, output_dir):
        callbacks = mock_callbacks()
        callbacks.is_cancelled = cancel_after(3)  # partition 1 and its two files

        entries, cancelled = copy_listed_files(open_fs, two_partitions, output_dir, new_manifest(), callbacks)

        assert cancelled is True
        assert [entry["local_filename"] for entry in entries] == ["p1/SYSTEM", "p1/NTUSER"]
        assert opened == {}

    def test_cancel_inside_another_partition_closes_it(self, two_partitions, opened, open_fs, output_dir):
        callbacks = mock_callbacks()
        callbacks.is_cancelled = cancel_after(5)  # ..., partition 2, its first file

        entries, cancelled = copy_listed_files(open_fs, two_partitions, output_dir, new_manifest(), callbacks)

        assert cancelled is True
        assert [entry["local_filename"] for entry in entries] == ["p1/SYSTEM", "p1/NTUSER", "p2/SYSTEM"]
        assert opened[2].read_paths == [HIVE]
        assert opened[2].closed is True
        assert files_below(output_dir) == ["p1/NTUSER", "p1/SYSTEM", "p2/SYSTEM"]

    def test_no_cancel_copies_everything(self, two_partitions, opened, open_fs, output_dir):
        entries, cancelled = copy_listed_files(
            open_fs, two_partitions, output_dir, new_manifest(), mock_callbacks(),
        )

        assert cancelled is False
        assert len(entries) == 4


# ---------------------------------------------------------------------------
# safe_name
# ---------------------------------------------------------------------------

def changed(name: str, original: str) -> str:
    """A changed name: ``~`` and eight hex characters of the SHA-256 of the original name."""
    return f"{name}~{hashlib.sha256(original.encode('utf-8', 'surrogatepass')).hexdigest()[:8]}"


class TestSafeName:
    @pytest.mark.parametrize("name", [
        "alice", "John Doe", "S-1-5-21-1111111111-2222222222-3333333333-1001",
        "müller", "com.apple.finder.plist", ".GlobalPreferences.plist", "a.b", "a..b", "a_b",
        "PROGRA~1", " leading space", "..hidden", "Local State", "a" * 120,
    ])
    def test_ordinary_name_is_unchanged(self, name):
        assert safe_name(name) == name

    @pytest.mark.parametrize("name, expected", [
        ("a/b", "a_b"),
        ("a\\b", "a_b"),
        ("../../etc/passwd", ".._.._etc_passwd"),
        ("..\\..\\boot.ini", ".._.._boot.ini"),
        ("/absolute", "_absolute"),
        ("C:\\Users", "C__Users"),
    ])
    def test_path_separators(self, name, expected):
        assert safe_name(name) == changed(expected, name)

    def test_characters_not_allowed_in_windows_file_names(self):
        name = 'a:b*c?d"e<f>g|h'

        assert safe_name(name) == changed("a_b_c_d_e_f_g_h", name)

    def test_control_characters(self):
        name = "a\x00b\nc\rd\te\x1ff"

        assert safe_name(name) == changed("a_b_c_d_e_f", name)

    @pytest.mark.parametrize("name, expected", [
        (".", "_"),
        ("..", "_"),
        ("...", "_"),
        ("", "_"),
        (" ", "_"),
        (". .", "_"),
        (" .. ", "_"),
        ("name.", "name"),
        ("name ", "name"),
        ("name. .", "name"),
        ("a/..", "a_"),
    ])
    def test_dots_and_spaces_at_the_end_are_removed(self, name, expected):
        assert safe_name(name) == changed(expected, name)

    @pytest.mark.parametrize("name, expected", [
        ("NUL", "_NUL"),
        ("con", "_con"),
        ("Aux", "_Aux"),
        ("PRN", "_PRN"),
        ("COM1.txt", "_COM1.txt"),
        ("lpt9.tar.gz", "_lpt9.tar.gz"),
        ("NUL.", "_NUL"),
        ("con ", "_con"),
    ])
    def test_name_windows_reserves_for_a_device(self, name, expected):
        assert safe_name(name) == changed(expected, name)

    @pytest.mark.parametrize("name", ["COM10", "COM0", "CONSOLE", "nul_file", "my.con", "LPT", "auxiliary.txt"])
    def test_name_that_only_looks_like_a_device(self, name):
        assert safe_name(name) == name

    def test_length_limit_is_in_bytes(self):
        assert safe_name("a" * 120) == "a" * 120
        assert safe_name("a" * 121) == changed("a" * 120, "a" * 121)
        assert safe_name("abcdefghij", max_bytes=4) == changed("abcd", "abcdefghij")
        # Two bytes per character: 60 characters fit into 120 bytes
        assert safe_name("ü" * 60) == "ü" * 60
        assert safe_name("ü" * 61) == changed("ü" * 60, "ü" * 61)
        # A character is never cut in two
        assert safe_name("a" + "ü" * 60) == changed("a" + "ü" * 59, "a" + "ü" * 60)
        assert safe_name("日本語" * 50, max_bytes=10) == changed("日本語", "日本語" * 50)

    @pytest.mark.parametrize("name", ["x" * 1000, "ü" * 500, "日" * 300, "a/b" * 100, "\U0001F600" * 100])
    def test_long_name_fits_into_a_file_name(self, name, tmp_path):
        """With the default limit: 120 bytes and the nine of the hash, below the 255 of a file system."""
        result = safe_name(name)

        assert len(result.encode("utf-8")) <= 129
        (tmp_path / result).write_bytes(b"x")
        assert safe_name(name, max_bytes=200) != result
        assert len(safe_name(name, max_bytes=200).encode("utf-8")) <= 209

    def test_name_cut_to_dots_only(self):
        assert safe_name("..secret", max_bytes=2) == changed("_", "..secret")
        assert safe_name("ab...cd", max_bytes=4) == changed("ab", "ab...cd")

    @pytest.mark.parametrize("first, second", [
        ("a:b", "a_b"),
        ("a/b", "a\\b"),
        ("a?b", "a*b"),
        (".", ".."),
        ("name.", "name"),
        ("name", "name "),
        ("NUL", "_NUL"),
        ("x" * 200, "x" * 201),
        ("x" * 120, "x" * 121),
        ("A:b", "a:B"),
    ])
    def test_two_names_of_the_evidence_do_not_become_the_same_name(self, first, second):
        assert safe_name(first) != safe_name(second)
        # ... also on a file system that ignores case
        assert safe_name(first).casefold() != safe_name(second).casefold()

    def test_same_name_gives_the_same_result_every_time(self):
        assert safe_name("a:b") == safe_name("a:b") == changed("a_b", "a:b")

    def test_value_that_is_not_a_string(self):
        assert safe_name(1001) == "1001"
        assert safe_name(None) == "None"

    @pytest.mark.parametrize("name", [
        "..", ".", "", "../x", "a/../b", "..\\x", "/", "\\", "a/b/c", "\x00", "..\x00",
        "....", "con/..", "x" * 300 + "/..", " ", ". .", "\udcff", "NUL", "a.",
    ])
    def test_result_is_one_path_part_inside_its_folder(self, name, tmp_path):
        result = safe_name(name)

        assert result not in ("", ".", "..")
        assert "/" not in result and "\\" not in result and "\x00" not in result
        assert not result.endswith((".", " "))
        assert (tmp_path / result).resolve().parent == tmp_path.resolve()


class TestRemovePartialOutput:
    """``remove_partial_output`` (moved here from Firefox Cache in #135)."""

    def test_failed_removal_logs_escaped_text(self, tmp_path, monkeypatch):
        """The output name can come from a manifest on the evidence."""
        logger = Mock()
        monkeypatch.setattr(listed_file_copy, "LOGGER", logger)
        # Removing a folder as a file fails with an OSError naming the path
        folder = tmp_path / "a\nb<i>.js"
        folder.mkdir()

        assert remove_partial_output(folder) is False

        assert folder.exists()
        logger.warning.assert_called_once()
        args = logger.warning.call_args.args
        assert all("\n" not in str(arg) and "<" not in str(arg) for arg in args)
        assert "a\\nb\\x3ci\\x3e.js" in args[1]
        # The OSError text names the path through repr(); its "<" is escaped too
        assert "\\x3ci\\x3e.js" in args[2]
