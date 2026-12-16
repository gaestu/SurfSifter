"""Chromium Extensions: scripts that cannot be read or copied (#135).

A script that the extension manifest names is copied, or recorded:

- on the evidence but cannot be read, or its copy cannot be written: a
  failed copy (note, run log, ``files`` entry with ``copy_status: error``,
  failed file in the statistics), and the run ends ``partial``. A partly
  written copy is removed.
- not found on the evidence (cannot be read and not in the file list):
  listed under ``missing_scripts`` of the extension in the run's
  ``manifest.json`` and in one run log line per extension; the status does
  not change (decided by the user, 2026-12-04).

On an E01 image the exception of the read does not tell the two apart:
``PyEwfTskFS`` raises a plain ``OSError`` ("path not found") for a path that
is not there, and ``stat()`` raises ``FileNotFoundError`` for every path it
cannot open. A script that ``stat()`` does not find is therefore looked up in
the file list. ``TskLikeFS`` below raises what ``PyEwfTskFS`` raises.
"""
from __future__ import annotations

import errno
import json
import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors.browser.chromium.extensions import ChromiumExtensionsExtractor
from extractors.browser.chromium.extensions import _scripts as scripts_module
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

EXT_ID = "abcdefghijklmnopabcdefghijklmnop"
EXT_DIR = f"Users/A/AppData/Local/Google/Chrome/User Data/Default/Extensions/{EXT_ID}/1.0_0"
BG = f"{EXT_DIR}/bg.js"
CONTENT = f"{EXT_DIR}/content.js"


class TskLikeFS(PartitionFS):
    """Raises what ``PyEwfTskFS`` raises.

    A read of a path that is not there raises a plain ``OSError``; ``stat()``
    raises ``FileNotFoundError`` for every path it cannot open. A path ending
    with one of ``UNOPENABLE`` is there but cannot be opened (for example an
    MFT entry that cannot be read).
    """

    UNOPENABLE: tuple = ()

    def _unopenable(self, path: str) -> bool:
        return any(path.endswith(name) for name in self.UNOPENABLE)

    def open_for_read(self, path: str):
        if self._unopenable(path):
            raise OSError(f"FS_Info_open: Unable to open file: Read error (/{path})")
        try:
            return super().open_for_read(path)
        except FileNotFoundError:
            raise OSError(
                "FS_Info_open: (tsk3.cpp:260) Unable to open file: Invalid API argument "
                f"(tsk_fs_file_open: path not found: /{path})"
            ) from None

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        # The listed read goes through open_for_stream (#227)
        if self._unopenable(path):
            raise OSError(f"FS_Info_open: Unable to open file: Read error (/{path})")
        try:
            yield from super().open_for_stream(path, chunk_size)
        except FileNotFoundError:
            raise OSError(
                "FS_Info_open: (tsk3.cpp:260) Unable to open file: Invalid API argument "
                f"(tsk_fs_file_open: path not found: /{path})"
            ) from None

    def stat(self, path: str):
        if self._unopenable(path):
            raise FileNotFoundError(f"Cannot stat {path}: Unable to open file")
        return super().stat(path)


def tsk_like(*unopenable: str) -> type:
    return type("TskLikeFSWith", (TskLikeFS,), {"UNOPENABLE": unopenable})


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def _write_extension(root, conn, evidence_id, partition_index, *, scripts=("content.js",),
                     background="bg.js", files=None, name="Ext"):
    manifest = {
        "name": name,
        "version": "1.0",
        "manifest_version": 3,
        "background": {"service_worker": background},
        "content_scripts": [{"js": list(scripts)}],
    }
    write_file(root, f"{EXT_DIR}/manifest.json", json.dumps(manifest).encode())
    files = {"bg.js": b"// background", "content.js": b"// content"} if files is None else files
    for rel_path, content in files.items():
        write_file(root, f"{EXT_DIR}/{rel_path}", content)
    add_to_file_list(conn, evidence_id, f"/{EXT_DIR}/manifest.json", partition_index)


def _list(conn, evidence_id, path, partition_index, deleted=False):
    add_to_file_list(conn, evidence_id, f"/{path}", partition_index)
    if deleted:
        conn.execute(
            "UPDATE file_list SET deleted = 1 WHERE evidence_id = ? AND file_path = ?"
            " AND COALESCE(partition_index, -1) = COALESCE(?, -1)",
            (evidence_id, f"/{path}", partition_index),
        )
        conn.commit()


def _run(fs, tmp_path, conn, case_context, callbacks=None):
    output_dir = tmp_path / "output"
    callbacks = callbacks or mock_callbacks()
    with pytest.MonkeyPatch.context() as mp:
        # The extension is Chrome's; the subject is the scripts, not the browser coverage
        search_only(mp, "chromium_extensions", ("chrome",))
        ChromiumExtensionsExtractor().run_extraction(
            fs, output_dir,
            {
                "evidence_id": case_context.evidence_id,
                "evidence_label": case_context.evidence_label,
                "evidence_conn": conn,
            },
            callbacks,
        )
    return output_dir, callbacks, json.loads((output_dir / "manifest.json").read_text())


def _finish_status(collector):
    collector.finish_run.assert_called_once()
    return collector.finish_run.call_args.kwargs["status"]


def _entries_for(manifest, path):
    return [f for f in manifest["files"] if f.get("source_path") == path]


def _copies_named(output_dir, name):
    return [p for p in output_dir.rglob(name) if p.is_file()]


def _audit_rows(conn, case_context):
    return {
        row[0]: row[1] for row in conn.execute(
            "SELECT source_path, status FROM extracted_files"
            " WHERE evidence_id = ? AND extractor_name = 'chromium_extensions'",
            (case_context.evidence_id,),
        )
    }


@pytest.fixture(params=["e01", "directory"])
def evidence(request, tmp_path, monkeypatch, evidence_db, case_context):
    """Partition 1 of an E01 stand-in, or directory evidence (rows with -1).

    Returns ``(root, partition_index, make_fs)``; ``make_fs(fs_class)`` gives
    the evidence filesystem.
    """
    roots = make_partition_roots(tmp_path, count=1)
    if request.param == "e01":
        patch_open_ewf_partition(monkeypatch, roots)
        return roots[1], 1, lambda fs_class=PartitionFS: fs_class(roots[1], 1, EWF_PATHS)
    return roots[1], -1, lambda fs_class=MountedFS: MountedFS(roots[1])


def _failing_read(monkeypatch, suffix, error=None):
    original = MountedFS.open_for_read
    original_stream = MountedFS.open_for_stream

    def open_for_read(self, path):
        if path.endswith(suffix):
            raise error or OSError(errno.EIO, "Read error")
        return original(self, path)

    # The listed read goes through open_for_stream (#227)
    def open_for_stream(self, path, chunk_size=65536):
        if path.endswith(suffix):
            raise error or OSError(errno.EIO, "Read error")
        return original_stream(self, path, chunk_size)

    monkeypatch.setattr(MountedFS, "open_for_read", open_for_read)
    monkeypatch.setattr(MountedFS, "open_for_stream", open_for_stream)


class TestScriptThatCannotBeRead:

    def test_is_a_failed_copy(self, evidence, tmp_path, monkeypatch, evidence_db, case_context, collector):
        root, partition_index, make_fs = evidence
        _write_extension(root, evidence_db, case_context.evidence_id, partition_index)
        _failing_read(monkeypatch, "bg.js")

        output_dir, callbacks, manifest = _run(make_fs(), tmp_path, evidence_db, case_context)

        assert manifest["status"] == "partial"
        (entry,) = _entries_for(manifest, BG)
        assert entry == {
            "source_path": BG,
            "logical_path": BG,
            "partition_index": partition_index,
            "type": "service_worker",
            "artifact_type": "extension_script",
            "copy_status": "error",
            "error": "[Errno 5] Read error",
        }
        assert f"Failed to copy {BG} (partition {partition_index}): [Errno 5] Read error" in manifest["notes"]
        assert any("Failed to copy" in text and "bg.js" in text for text in logged_texts(callbacks))
        collector.report_failed.assert_called_once_with(
            case_context.evidence_id, "chromium_extensions", files=1
        )
        assert _finish_status(collector) == "partial"
        assert _audit_rows(evidence_db, case_context)["/" + BG] == "error"

        (ext,) = manifest["extensions"]
        assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["content.js"]
        assert ext["missing_scripts"] == []
        assert _copies_named(output_dir, "bg.js") == []

    def test_listed_in_the_file_list_is_a_failed_copy_on_e01(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector,
    ):
        """Read and stat() both fail as on an E01: the file list decides."""
        roots = make_partition_roots(tmp_path, count=1)
        fs_class = tsk_like("bg.js")
        patch_open_ewf_partition(monkeypatch, roots, fs_class=fs_class)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)
        _list(evidence_db, case_context.evidence_id, BG, 1)

        _, _, manifest = _run(fs_class(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        assert manifest["status"] == "partial"
        (entry,) = _entries_for(manifest, BG)
        assert entry["copy_status"] == "error"
        assert "Read error" in entry["error"]
        assert manifest["extensions"][0]["missing_scripts"] == []
        assert _finish_status(collector) == "partial"

    @pytest.mark.parametrize("listed_on, expected", [(1, "missing"), (2, "failed")])
    def test_only_rows_of_the_extensions_partition_count(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector, listed_on, expected,
    ):
        """The extension is on partition 2, which is opened for it."""
        roots = make_partition_roots(tmp_path, count=2)
        fs_class = tsk_like("bg.js")
        patch_open_ewf_partition(monkeypatch, roots, fs_class=fs_class)
        _write_extension(roots[2], evidence_db, case_context.evidence_id, 2)
        _list(evidence_db, case_context.evidence_id, BG, listed_on)

        _, _, manifest = _run(fs_class(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        (ext,) = manifest["extensions"]
        assert ext["partition_index"] == 2
        if expected == "failed":
            assert manifest["status"] == "partial"
            assert [e["partition_index"] for e in _entries_for(manifest, BG)] == [2]
        else:
            assert manifest["status"] == "ok"
            assert [m["source_path"] for m in ext["missing_scripts"]] == [BG]
            assert _entries_for(manifest, BG) == []

    def test_file_list_query_error_makes_a_failed_copy(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector,
    ):
        """A script that cannot be shown to be absent is a failed copy."""
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1,
                         files={"content.js": b"// content"})
        conn = FileListFailure(evidence_db, fail=lambda sql: "file_name IN" in sql)

        _, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, conn, case_context)

        assert manifest["status"] == "partial"
        (entry,) = _entries_for(manifest, BG)
        assert entry["copy_status"] == "error"
        assert entry["error"].endswith("; the file list could not be checked: database is locked")
        assert manifest["extensions"][0]["missing_scripts"] == []
        assert _finish_status(collector) == "partial"


class TestScriptNotOnTheEvidence:

    def test_is_recorded_with_the_extension(
        self, evidence, tmp_path, evidence_db, case_context, collector,
    ):
        root, partition_index, make_fs = evidence
        _write_extension(root, evidence_db, case_context.evidence_id, partition_index,
                         files={"content.js": b"// content"})
        fs = make_fs(tsk_like()) if partition_index == 1 else make_fs()

        output_dir, callbacks, manifest = _run(fs, tmp_path, evidence_db, case_context)

        assert manifest["status"] == "ok"
        assert manifest["notes"] == []
        (ext,) = manifest["extensions"]
        (missing,) = ext["missing_scripts"]
        error = missing.pop("error")
        assert missing == {
            "relative_path": "bg.js",
            "source_path": BG,
            "partition_index": partition_index,
            "type": "service_worker",
            "listed_as_deleted": False,
        }
        assert "bg.js" in error
        assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["content.js"]

        lines = [
            call.args for call in callbacks.on_log.call_args_list
            if "not found on the evidence" in call.args[0]
        ]
        assert lines == [(
            f"1 script(s) named in the manifest of Ext ({EXT_ID}, partition {partition_index})"
            " were not found on the evidence (could not be read and are not in the file list):"
            " bg.js; see missing_scripts under extensions in the run's manifest.json",
            "info",
        )]

        assert _entries_for(manifest, BG) == []
        assert "/" + BG not in _audit_rows(evidence_db, case_context)
        collector.report_failed.assert_not_called()
        assert _finish_status(collector) == "success"
        assert _copies_named(output_dir, "bg.js") == []

    def test_listed_only_as_deleted(self, tmp_path, monkeypatch, evidence_db, case_context, collector):
        roots = make_partition_roots(tmp_path, count=1)
        fs_class = tsk_like()
        patch_open_ewf_partition(monkeypatch, roots, fs_class=fs_class)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1,
                         files={"content.js": b"// content"})
        _list(evidence_db, case_context.evidence_id, BG, 1, deleted=True)

        _, _, manifest = _run(fs_class(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        assert manifest["status"] == "ok"
        (missing,) = manifest["extensions"][0]["missing_scripts"]
        assert missing["source_path"] == BG
        assert missing["listed_as_deleted"] is True
        assert _finish_status(collector) == "success"

    def test_does_not_take_an_output_name(self, tmp_path, monkeypatch, evidence_db, case_context):
        """``A.js`` is missing; ``a.js`` keeps its own name (#115 numbering)."""
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1,
                         scripts=("A.js", "a.js"),
                         files={"bg.js": b"// background", "a.js": b"// a"})

        output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        (ext,) = manifest["extensions"]
        scripts = {s["relative_path"]: (output_dir / s["local_path"]) for s in ext["extracted_scripts"]}
        assert scripts["a.js"].name == "a.js"
        assert [m["relative_path"] for m in ext["missing_scripts"]] == ["A.js"]

    def test_many_missing_scripts_give_one_escaped_line(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector,
    ):
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        odd = "a\nb<c>.js"
        names = [odd] + [f"lib/s{i:03d}.js" for i in range(300)]
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1,
                         scripts=names, name="Ext\n<b>name</b>")

        _, callbacks, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        assert manifest["status"] == "ok"
        missing = manifest["extensions"][0]["missing_scripts"]
        assert sorted(m["relative_path"] for m in missing) == sorted(names)
        lines = [
            call.args[0] for call in callbacks.on_log.call_args_list
            if "not found on the evidence" in call.args[0]
        ]
        assert len(lines) == 1
        (line,) = lines
        assert line.startswith(
            f"301 script(s) named in the manifest of Ext\\n\\x3cb\\x3ename\\x3c/b\\x3e ({EXT_ID}, partition 1)"
        )
        assert "a\\nb\\x3cc\\x3e.js, lib/s000.js" in line
        assert line.endswith(
            "and 296 more; see missing_scripts under extensions in the run's manifest.json"
        )
        assert "\n" not in line and "<" not in line
        assert len(line) < 1000


def test_extracted_line_escapes_the_extension_name(tmp_path, monkeypatch, evidence_db, case_context):
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1, name="Ext\n<i>x</i>")

    _, callbacks, _ = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

    lines = [
        call.args[0] for call in callbacks.on_log.call_args_list
        if call.args[0].startswith("Extracted ")
    ]
    assert lines == ["Extracted 2 script(s) for Ext\\n\\x3ci\\x3ex\\x3c/i\\x3e"]


class TestCopyThatCannotBeWritten:

    @pytest.fixture
    def partial_write(self, monkeypatch):
        """Writing a copy of bg.js writes half of it, then fails (full disk)."""

        class HalfWriter:
            def __init__(self, handle):
                self._handle = handle

            def write(self, data):
                self._handle.write(data[: len(data) // 2])
                self._handle.flush()
                raise OSError(errno.ENOSPC, "No space left on device")

            def fileno(self):
                return self._handle.fileno()

            def __enter__(self):
                return self

            def __exit__(self, *exc_info):
                self._handle.close()

        def fake_open(path, mode="r", *args, **kwargs):
            handle = open(path, mode, *args, **kwargs)
            if Path(path).name == "bg.js":
                return HalfWriter(handle)
            return handle

        monkeypatch.setattr(scripts_module, "open", fake_open, raising=False)

    def test_leaves_no_copy(self, tmp_path, monkeypatch, evidence_db, case_context, collector, partial_write):
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)

        output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        assert _copies_named(output_dir, "bg.js") == []
        assert manifest["status"] == "partial"
        (entry,) = _entries_for(manifest, BG)
        assert entry["copy_status"] == "error"
        assert entry["error"] == "the copy could not be written: [Errno 28] No space left on device"
        assert "path" not in entry
        (ext,) = manifest["extensions"]
        assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["content.js"]
        assert _finish_status(collector) == "partial"

    def test_copy_that_cannot_be_removed_is_named(
        self, tmp_path, monkeypatch, evidence_db, case_context, partial_write,
    ):
        monkeypatch.setattr(
            "extractors.browser.chromium.extensions._scripts.remove_partial_output",
            lambda path: False,
        )
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)

        output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        (left,) = _copies_named(output_dir, "bg.js")
        (entry,) = _entries_for(manifest, BG)
        assert entry["copy_status"] == "error"
        assert entry["error"].endswith("; the partly written copy could not be removed")
        assert (output_dir / entry["path"]) == left
        assert entry["local_filename"] == left.relative_to(output_dir).as_posix()
        assert manifest["status"] == "partial"


def test_cancel_during_the_scripts_of_the_last_extension(
    tmp_path, monkeypatch, evidence_db, case_context, collector,
):
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)
    fs = PartitionFS(roots[1], 1, EWF_PATHS)
    callbacks = mock_callbacks()
    # Cancelled once the first script was read
    callbacks.is_cancelled = Mock(side_effect=lambda: any(p.endswith(".js") for p in fs.read_paths))

    _, _, manifest = _run(fs, tmp_path, evidence_db, case_context, callbacks)

    (ext,) = manifest["extensions"]
    assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["bg.js"]
    assert manifest["status"] == "cancelled"
    assert _finish_status(collector) == "cancelled"


def _write_manifest(root, conn, evidence_id, manifest, files):
    write_file(root, f"{EXT_DIR}/manifest.json", json.dumps(manifest).encode())
    for rel_path, content in files.items():
        write_file(root, f"{EXT_DIR}/{rel_path}", content)
    add_to_file_list(conn, evidence_id, f"/{EXT_DIR}/manifest.json", 1)


def _manifest(**fields):
    return {"name": "Ext", "version": "1.0", "manifest_version": 2, **fields}


def _records(manifest, ext):
    """Every script record of the run: copies, missing scripts and error entries."""
    copied = [s["source_path"] for s in ext["extracted_scripts"]]
    missing = [m["source_path"] for m in ext["missing_scripts"]]
    errors = [
        f["source_path"] for f in manifest["files"]
        if f.get("artifact_type") == "extension_script" and f.get("copy_status") == "error"
    ]
    return copied, missing, errors


def _copies_without_entry(output_dir, manifest):
    """Script copies in the output folder that no ``files`` entry names."""
    named = {(output_dir / f["path"]) for f in manifest["files"] if f.get("path")}
    return [
        p for p in output_dir.rglob("*")
        if p.is_file() and p.name != "manifest.json" and p not in named
    ]


class TestOutputPathTakenByAnotherScript:
    """Two script paths whose output paths are a file and a folder of the
    same name. The second one cannot be written; it is a failed copy with a
    true error, and the copy of the first is not touched."""

    @pytest.mark.parametrize("first, second, file_first", [
        # The file is written first, then the folder cannot be made
        ("x?.js", "x_.js/b.js", True),
        ("a:b.js", "a_b.js/x.js", True),
        # The folder is made first, then the file cannot be created
        ("a_b.js/x.js", "a|b.js", False),
    ])
    def test_second_is_a_failed_copy(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector, first, second, file_first,
    ):
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        files = {first: b"// first", second: b"// second"}
        _write_manifest(roots[1], evidence_db, case_context.evidence_id,
                        _manifest(content_scripts=[{"js": [first, second]}]), files)

        output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        (ext,) = manifest["extensions"]
        (copied,) = ext["extracted_scripts"]
        assert copied["relative_path"] == first
        assert (output_dir / copied["local_path"]).read_bytes() == b"// first"
        (entry,) = _entries_for(manifest, f"{EXT_DIR}/{second}")
        assert entry["copy_status"] == "error"
        assert entry["error"].startswith("the copy could not be written: ")
        assert "partly written" not in entry["error"]
        assert "path" not in entry and "local_filename" not in entry
        assert manifest["status"] == "partial"
        assert _copies_without_entry(output_dir, manifest) == []
        # The folder of the first script and its copy are still there
        if not file_first:
            assert (output_dir / copied["local_path"]).is_file()


class TestManifestValuesOfAnotherType:
    """Manifest values from the evidence that are not lists (#135 review)."""

    @pytest.mark.parametrize("fields", [
        {"background": {"scripts": 1}},
        {"content_scripts": 5},
        {"content_scripts": [{"js": 5}]},
    ])
    def test_extension_and_scripts_are_recorded(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector, fields,
    ):
        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots)
        manifest_fields = dict(fields, web_accessible_resources=["r.js", "gone.js"])
        _write_manifest(roots[1], evidence_db, case_context.evidence_id,
                        _manifest(**manifest_fields), {"r.js": b"// r"})

        output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

        (ext,) = manifest["extensions"]
        copied, missing, errors = _records(manifest, ext)
        assert copied == [f"{EXT_DIR}/r.js"]
        assert missing == [f"{EXT_DIR}/gone.js"]
        assert errors == []
        assert ext["extracted_scripts"][0]["type"] == "resource"
        assert manifest["status"] == "ok"
        assert _copies_without_entry(output_dir, manifest) == []


def test_an_error_after_the_copy_removes_it_and_records_the_script(
    tmp_path, monkeypatch, evidence_db, case_context, collector,
):
    """No copy is left without a record, whatever fails after it was written."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)
    original = scripts_module.classify_script_type
    calls = []

    def classify(script_path, ext_info):
        calls.append(script_path)
        # The first call for bg.js is the one for its copy
        if script_path == "bg.js" and calls.count("bg.js") == 1:
            raise RuntimeError("unexpected")
        return original(script_path, ext_info)

    monkeypatch.setattr(scripts_module, "classify_script_type", classify)

    output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

    (ext,) = manifest["extensions"]
    copied, missing, errors = _records(manifest, ext)
    assert copied == [CONTENT]
    assert missing == []
    assert errors == [BG]
    (entry,) = _entries_for(manifest, BG)
    assert entry["error"] == "the script could not be processed: unexpected"
    assert _copies_named(output_dir, "bg.js") == []
    assert manifest["status"] == "partial"


def test_an_error_after_a_copy_that_cannot_be_removed(
    tmp_path, monkeypatch, evidence_db, case_context, collector,
):
    """The copy that is left is named, and the traceback goes to the
    application log with the evidence text escaped."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1, name="Ext\n<b>")
    original = scripts_module.classify_script_type
    calls = []

    def classify(script_path, ext_info):
        calls.append(script_path)
        if script_path == "bg.js" and calls.count("bg.js") == 1:
            raise RuntimeError("unexpected")
        return original(script_path, ext_info)

    monkeypatch.setattr(scripts_module, "classify_script_type", classify)
    monkeypatch.setattr(scripts_module, "remove_partial_output", lambda path: False)
    logger = Mock()
    monkeypatch.setattr(scripts_module, "LOGGER", logger)

    output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

    (left,) = _copies_named(output_dir, "bg.js")
    (entry,) = _entries_for(manifest, BG)
    assert entry["error"] == (
        "the script could not be processed: unexpected; the copy could not be removed"
    )
    assert (output_dir / entry["path"]) == left
    assert manifest["status"] == "partial"
    (warning,) = [
        c for c in logger.warning.call_args_list
        if c.args and "could not be processed" in c.args[0]
    ]
    assert warning.kwargs == {"exc_info": True}
    assert warning.args[1:] == ("bg.js", "Ext\\n\\x3cb\\x3e")


def _rerun_into_same_folder(tmp_path, monkeypatch, evidence_db, case_context, change=None):
    """Run once, remove the run's manifest.json (as after a run that was
    stopped), let ``change(root, ext_folder)`` change the evidence or the
    output, and run into the same output folder again."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)
    output_dir, _, first = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)
    assert first["status"] == "ok"
    (ext,) = first["extensions"]
    ext_folder = (output_dir / ext["file_path"]).parent
    (output_dir / "manifest.json").unlink()
    if change is not None:
        change(roots[1], ext_folder)
    return _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)


class TestOutputFolderOfAnEarlierRun:
    """A run into an output folder that still holds the copies of an earlier
    run (the Extraction tab keeps a folder without manifest.json)."""

    def test_copies_of_the_earlier_run_are_replaced(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector,
    ):
        def change(root, ext_folder):
            write_file(root, BG, b"// background, second run")

        output_dir, _, manifest = _rerun_into_same_folder(
            tmp_path, monkeypatch, evidence_db, case_context, change,
        )

        assert manifest["status"] == "ok"
        (ext,) = manifest["extensions"]
        copies = {s["relative_path"]: (output_dir / s["local_path"]) for s in ext["extracted_scripts"]}
        assert sorted(copies) == ["bg.js", "content.js"]
        assert copies["bg.js"].read_bytes() == b"// background, second run"
        assert copies["content.js"].read_bytes() == b"// content"
        assert [f for f in manifest["files"] if f.get("copy_status") == "error"] == []

    def test_a_folder_at_the_output_path_is_not_touched(
        self, tmp_path, monkeypatch, evidence_db, case_context, collector,
    ):
        def change(root, ext_folder):
            (ext_folder / "bg.js").unlink()
            (ext_folder / "bg.js").mkdir()
            (ext_folder / "bg.js" / "kept.txt").write_bytes(b"kept")

        output_dir, _, manifest = _rerun_into_same_folder(
            tmp_path, monkeypatch, evidence_db, case_context, change,
        )

        (ext,) = manifest["extensions"]
        assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["content.js"]
        (entry,) = _entries_for(manifest, BG)
        assert entry["copy_status"] == "error"
        assert "path" not in entry
        folder = (output_dir / ext["file_path"]).parent / "bg.js"
        assert (folder / "kept.txt").read_bytes() == b"kept"
        assert manifest["status"] == "partial"


class TestWriteCopy:
    """``_write_copy`` at an output path that is taken."""

    def test_replaces_a_file_this_run_did_not_create(self, tmp_path):
        dest = tmp_path / "bg.js"
        dest.write_bytes(b"old")

        assert scripts_module._write_copy(dest, b"new", set()) is None

        assert dest.read_bytes() == b"new"

    def test_never_writes_over_a_file_this_run_created(self, tmp_path):
        written = set()
        dest = tmp_path / "bg.js"
        assert scripts_module._write_copy(dest, b"first", written) is None

        failure = scripts_module._write_copy(dest, b"second", written)

        assert failure is not None and failure.left_path is None
        assert "File exists" in failure.error
        assert dest.read_bytes() == b"first"

    def test_a_hard_link_to_a_file_this_run_created_is_the_same_file(self, tmp_path):
        """Another path, one file: on a file system that treats two
        spellings as one name the paths differ too."""
        written = set()
        first = tmp_path / "a.js"
        assert scripts_module._write_copy(first, b"first", written) is None
        other = tmp_path / "A_.js"
        os.link(first, other)

        failure = scripts_module._write_copy(other, b"second", written)

        assert failure is not None
        assert first.read_bytes() == b"first"
        assert other.read_bytes() == b"first"

    def test_a_link_is_not_touched(self, tmp_path):
        target = tmp_path / "target.txt"
        target.write_bytes(b"target")
        dest = tmp_path / "bg.js"
        try:
            dest.symlink_to(target)
        except OSError:
            pytest.skip("symbolic links cannot be made here")

        failure = scripts_module._write_copy(dest, b"new", set())

        assert failure is not None and failure.left_path is None
        assert dest.is_symlink()
        assert target.read_bytes() == b"target"

    def test_a_folder_is_not_touched(self, tmp_path):
        dest = tmp_path / "bg.js"
        dest.mkdir()
        (dest / "kept.txt").write_bytes(b"kept")

        failure = scripts_module._write_copy(dest, b"new", set())

        assert failure is not None and failure.left_path is None
        assert (dest / "kept.txt").read_bytes() == b"kept"


@pytest.mark.parametrize("target", ["same.js", "manifest.json"])
def test_two_scripts_in_one_output_file(
    tmp_path, monkeypatch, evidence_db, case_context, collector, target,
):
    """The output name of a script leads to a file that this run wrote (the
    copy of another script, or the extension's manifest.json): it is a failed
    copy and the file is not touched."""
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    _write_extension(roots[1], evidence_db, case_context.evidence_id, 1)
    original = scripts_module.claim_name

    def claim_name(stem, used, suffix=""):
        if suffix == ".js":
            return target
        return original(stem, used, suffix)

    monkeypatch.setattr(scripts_module, "claim_name", claim_name)

    output_dir, _, manifest = _run(PartitionFS(roots[1], 1, EWF_PATHS), tmp_path, evidence_db, case_context)

    (ext,) = manifest["extensions"]
    folder = (output_dir / ext["file_path"]).parent
    copied, missing, errors = _records(manifest, ext)
    if target == "same.js":
        assert copied == [BG] and errors == [CONTENT]
        assert (folder / "same.js").read_bytes() == b"// background"
    else:
        assert copied == [] and errors == [BG, CONTENT]
    assert json.loads((folder / "manifest.json").read_text())["name"] == "Ext"
    assert manifest["status"] == "partial"


class TestFolderAtTheScriptPath:
    """A manifest path that names a folder: no script file is there."""

    def test_is_missing(self, evidence, tmp_path, evidence_db, case_context, collector):
        root, partition_index, make_fs = evidence
        _write_extension(root, evidence_db, case_context.evidence_id, partition_index,
                         scripts=("lib.js",))
        (root / EXT_DIR / "lib.js").mkdir()
        (root / EXT_DIR / "lib.js" / "inner.js").write_bytes(b"// inner")
        fs = make_fs(tsk_like()) if partition_index == 1 else make_fs()

        _, _, manifest = _run(fs, tmp_path, evidence_db, case_context)

        assert manifest["status"] == "ok"
        (ext,) = manifest["extensions"]
        assert [m["relative_path"] for m in ext["missing_scripts"]] == ["lib.js"]
        assert _entries_for(manifest, f"{EXT_DIR}/lib.js") == []
        assert _finish_status(collector) == "success"

    def test_a_file_this_run_wrote_is_never_written_over(self, tmp_path):
        """Two script paths that lead to one file: the second is a failed
        copy and the first copy stays; a leftover of an earlier run and a
        link are told apart from it by the identity of the file."""
        dest = tmp_path / "bg.js"
        written = set()

        assert scripts_module._write_copy(dest, b"first", written) is None
        failure = scripts_module._write_copy(dest, b"second", written)

        assert failure is not None and failure.left_path is None
        assert "File exists" in failure.error
        assert dest.read_bytes() == b"first"

        # The same file seen by a later run (nothing written yet): replaced
        assert scripts_module._write_copy(dest, b"later run", set()) is None
        assert dest.read_bytes() == b"later run"

        # A link at the output path is never followed or replaced
        target = tmp_path / "outside.txt"
        target.write_bytes(b"outside")
        link = tmp_path / "content.js"
        link.symlink_to(target)
        failure = scripts_module._write_copy(link, b"x", set())
        assert failure is not None and failure.left_path is None
        assert link.is_symlink() and target.read_bytes() == b"outside"
