"""Chromium Extensions: the same extension on two partitions or of two users (#115).

The same extension folder at the same path on two partitions, or in the
profiles of two users with the same profile name on one partition, gives
an extension for each, with the Preferences data of its own profile folder
and partition, and copies that do not overwrite each other.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from extractors._shared.extracted_files_audit import record_browser_files
from extractors._shared.timestamps import webkit_to_iso
from extractors.browser.chromium.extensions import ChromiumExtensionsExtractor
from extractors.browser.chromium.extensions._output_names import claim_name, safe_version
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

EXT_ID = "abcdefghijklmnopabcdefghijklmnop"
VERSION = "1.0_0"


def _profile_dir(user: str = "A") -> str:
    return f"Users/{user}/AppData/Local/Google/Chrome/User Data/Default"


def _install_time(marker: int) -> str:
    return str(13_300_000_000_000_000 + marker * 1_000_000_000_000)


def _write_extension(conn, evidence_id, root, partition_index, user, marker, *, prefs_state=None):
    """Write an extension (and Preferences, if a state is given) of one user.

    ``marker`` makes the content of each copy different. Returns the manifest
    path as the file system gives it (without leading ``/``).
    """
    profile_dir = _profile_dir(user)
    ext_dir = f"{profile_dir}/Extensions/{EXT_ID}/{VERSION}"
    manifest = {
        "name": f"Extension {marker}",
        "version": "1.0",
        "manifest_version": 3,
        "background": {"service_worker": "bg.js"},
    }
    write_file(root, f"{ext_dir}/manifest.json", json.dumps(manifest).encode())
    write_file(root, f"{ext_dir}/bg.js", f"// script {marker}".encode())
    add_to_file_list(conn, evidence_id, f"/{ext_dir}/manifest.json", partition_index)
    if prefs_state is not None:
        prefs = {
            "extensions": {
                "settings": {
                    EXT_ID: {
                        "state": prefs_state,
                        "install_time": _install_time(marker),
                        "location": 1,
                    }
                }
            }
        }
        write_file(root, f"{profile_dir}/Preferences", json.dumps(prefs).encode())
        add_to_file_list(conn, evidence_id, f"/{profile_dir}/Preferences", partition_index)
    return f"{ext_dir}/manifest.json"


@pytest.fixture
def roots(tmp_path, monkeypatch):
    roots = make_partition_roots(tmp_path, count=2)
    patch_open_ewf_partition(monkeypatch, roots)
    return roots


def _config(evidence_db, case_context):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


def _extract(tmp_path, roots, evidence_db, case_context):
    output_dir = tmp_path / "output"
    callbacks = mock_callbacks()
    with pytest.MonkeyPatch.context() as mp:
        # The files are Chrome's; the subject is partitions, not the browser coverage
        search_only(mp, "chromium_extensions", ("chrome",))
        ChromiumExtensionsExtractor().run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), output_dir,
            _config(evidence_db, case_context), callbacks,
        )
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return output_dir, callbacks, manifest


def _by_partition(entries):
    return sorted(entries, key=lambda e: e["partition_index"])


class TestSameExtensionOnTwoPartitions:

    @pytest.fixture
    def manifest_path(self, roots, evidence_db, case_context):
        # Disabled on partition 1, enabled on partition 2
        for partition_index, root in roots.items():
            path = _write_extension(
                evidence_db, case_context.evidence_id, root, partition_index, "A",
                marker=partition_index, prefs_state=partition_index - 1,
            )
        return path

    def test_extracted_from_both_partitions(self, tmp_path, roots, evidence_db, case_context, manifest_path):
        output_dir, callbacks, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        extensions = _by_partition(manifest["extensions"])
        assert [e["partition_index"] for e in extensions] == [1, 2]
        assert all(e["source_path"] == manifest_path for e in extensions)
        assert [e["name"] for e in extensions] == ["Extension 1", "Extension 2"]

        # Each extension has its own copy, with the content of its partition
        folders = [(output_dir / e["file_path"]).parent for e in extensions]
        assert folders[0] != folders[1]
        for ext, folder, partition_index in zip(extensions, folders, (1, 2)):
            assert folder.parent == output_dir
            assert f"_p{partition_index}_" in folder.name
            content = (roots[partition_index] / manifest_path.lstrip("/")).read_bytes()
            assert (output_dir / ext["file_path"]).read_bytes() == content
            assert ext["sha256"] == hashlib.sha256(content).hexdigest()
            assert (folder / "bg.js").read_bytes() == f"// script {partition_index}".encode()

        assert manifest["status"] == "ok"
        assert "skipped_files" not in manifest
        assert "failed_files" not in manifest
        callbacks.on_error.assert_not_called()

    def test_preferences_merged_within_the_same_partition(
        self, tmp_path, roots, evidence_db, case_context, manifest_path,
    ):
        output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        first, second = _by_partition(manifest["extensions"])
        assert first["enabled"] == 0
        assert first["install_time_utc"] == webkit_to_iso(int(_install_time(1)))
        assert second["enabled"] == 1
        assert second["install_time_utc"] == webkit_to_iso(int(_install_time(2)))

        # Each Preferences file is copied on its own, with its partition
        prefs_files = _by_partition(manifest["preferences_files"])
        assert [p["partition_index"] for p in prefs_files] == [1, 2]
        assert prefs_files[0]["dest_path"] != prefs_files[1]["dest_path"]
        for prefs_file, partition_index in zip(prefs_files, (1, 2)):
            expected = (roots[partition_index] / prefs_file["source_path"].lstrip("/")).read_bytes()
            assert (output_dir / prefs_file["dest_path"]).read_bytes() == expected

    def test_ingested_with_the_partition_of_each(self, tmp_path, roots, evidence_db, case_context, manifest_path):
        output_dir, _, _ = _extract(tmp_path, roots, evidence_db, case_context)

        result = ChromiumExtensionsExtractor().run_ingestion(
            output_dir, evidence_db, case_context.evidence_id,
            _config(evidence_db, case_context), mock_callbacks(),
        ).counts

        assert result["extensions"] == 2
        rows = evidence_db.execute(
            "SELECT partition_index, name, enabled, install_time FROM browser_extensions"
            " WHERE evidence_id = ? ORDER BY partition_index",
            (case_context.evidence_id,),
        ).fetchall()
        assert [tuple(row) for row in rows] == [
            (1, "Extension 1", 0, webkit_to_iso(int(_install_time(1)))),
            (2, "Extension 2", 1, webkit_to_iso(int(_install_time(2)))),
        ]

    def test_extracted_files_audit_has_the_files_of_both_partitions(
        self, tmp_path, roots, evidence_db, case_context, manifest_path,
    ):
        output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        rows = evidence_db.execute(
            "SELECT source_path, partition_index, dest_rel_path, dest_filename, file_type,"
            " status, sha256"
            " FROM extracted_files WHERE evidence_id = ? AND extractor_name = 'chromium_extensions'"
            " ORDER BY partition_index, source_path",
            (case_context.evidence_id,),
        ).fetchall()

        # The audit records evidence paths, normalised with a leading "/"
        audit_manifest = "/" + manifest_path
        audit_script = audit_manifest.rsplit("/", 1)[0] + "/bg.js"
        audit_prefs = f"/{_profile_dir()}/Preferences"
        assert [(row[0], row[1], row[4], row[5]) for row in rows] == [
            (audit_script, 1, "extension_script", "ok"),
            (audit_manifest, 1, "extension_manifest", "ok"),
            (audit_prefs, 1, "chromium_preferences", "ok"),
            (audit_script, 2, "extension_script", "ok"),
            (audit_manifest, 2, "extension_manifest", "ok"),
            (audit_prefs, 2, "chromium_preferences", "ok"),
        ]
        # The copies are named relative to the output folder, one per
        # partition; the file name column holds only the file name
        assert len({row[2] for row in rows}) == 6
        assert all(f"_p{row[1]}_" in row[2] for row in rows)
        assert all(row[3] == row[2].rsplit("/", 1)[-1] for row in rows)

        # The Preferences copies are hashed
        for prefs_file in manifest["preferences_files"]:
            content = (output_dir / prefs_file["dest_path"]).read_bytes()
            assert prefs_file["sha256"] == hashlib.sha256(content).hexdigest()
            assert prefs_file["size_bytes"] == len(content)
        assert {row[6] for row in rows if row[4] == "chromium_preferences"} == {
            p["sha256"] for p in manifest["preferences_files"]
        }


def test_preferences_of_another_partition_are_not_merged(tmp_path, roots, evidence_db, case_context):
    """An extension without Preferences on its partition gets none from another."""
    _write_extension(evidence_db, case_context.evidence_id, roots[1], 1, "A", marker=1)
    _write_extension(
        evidence_db, case_context.evidence_id, roots[2], 2, "A", marker=2, prefs_state=0,
    )

    _, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    first, second = _by_partition(manifest["extensions"])
    # No state data on its partition: the state is unknown (#160)
    assert first["enabled"] is None
    assert "preferences_path" not in first
    assert "install_time_utc" not in first
    assert second["enabled"] == 0
    assert second["preferences_path"].endswith("/Default/Preferences")


def test_two_users_with_the_same_profile_name_on_one_partition(tmp_path, roots, evidence_db, case_context):
    """Users A and B both have the profile Default and the same extension."""
    path_a = _write_extension(
        evidence_db, case_context.evidence_id, roots[1], 1, "A", marker=1, prefs_state=0,
    )
    path_b = _write_extension(
        evidence_db, case_context.evidence_id, roots[1], 1, "B", marker=2, prefs_state=1,
    )

    output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    by_path = {e["source_path"]: e for e in manifest["extensions"]}
    assert set(by_path) == {path_a, path_b}
    assert by_path[path_a]["enabled"] == 0
    assert by_path[path_a]["install_time_utc"] == webkit_to_iso(int(_install_time(1)))
    assert by_path[path_b]["enabled"] == 1
    assert by_path[path_b]["install_time_utc"] == webkit_to_iso(int(_install_time(2)))

    # Own copies of the manifest, the script and the Preferences of each user
    assert (output_dir / by_path[path_a]["file_path"]).parent != (output_dir / by_path[path_b]["file_path"]).parent
    assert (output_dir / by_path[path_a]["file_path"]).parent.joinpath("bg.js").read_bytes() == b"// script 1"
    assert (output_dir / by_path[path_b]["file_path"]).parent.joinpath("bg.js").read_bytes() == b"// script 2"
    dest_paths = {p["dest_path"] for p in manifest["preferences_files"]}
    assert len(dest_paths) == 2
    assert manifest["status"] == "ok"


def test_output_names_with_the_same_hash_do_not_overwrite(tmp_path, roots, evidence_db, case_context, monkeypatch):
    """Two paths whose hashes are equal still get folders of their own."""
    monkeypatch.setattr(
        "extractors.browser.chromium.extensions._output_names._path_hash",
        lambda evidence_path: "00000000",
    )
    path_a = _write_extension(
        evidence_db, case_context.evidence_id, roots[1], 1, "A", marker=1, prefs_state=0,
    )
    path_b = _write_extension(
        evidence_db, case_context.evidence_id, roots[1], 1, "B", marker=2, prefs_state=1,
    )

    output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    by_path = {e["source_path"]: e for e in manifest["extensions"]}
    folder_a = (output_dir / by_path[path_a]["file_path"]).parent
    folder_b = (output_dir / by_path[path_b]["file_path"]).parent
    assert folder_a != folder_b
    assert folder_a.joinpath("bg.js").read_bytes() == b"// script 1"
    assert folder_b.joinpath("bg.js").read_bytes() == b"// script 2"
    prefs_copies = [(output_dir / p["dest_path"]) for p in manifest["preferences_files"]]
    assert len(set(prefs_copies)) == 2
    assert all(p.name.endswith("_Preferences.json") for p in prefs_copies)
    assert {p.read_bytes() for p in prefs_copies} == {
        (roots[1] / _profile_dir(user).lstrip("/") / "Preferences").read_bytes() for user in "AB"
    }


def test_script_path_outside_the_extension_folder_is_not_copied(tmp_path, roots, evidence_db, case_context):
    profile_dir = _profile_dir("A")
    ext_dir = f"{profile_dir}/Extensions/{EXT_ID}/{VERSION}"
    escape = "../../../../../../../../escaped.js"
    manifest = {
        "name": "Extension",
        "version": "1.0",
        "manifest_version": 3,
        "background": {"service_worker": "bg.js"},
        "content_scripts": [{"js": [escape]}],
    }
    write_file(roots[1], f"{ext_dir}/manifest.json", json.dumps(manifest).encode())
    write_file(roots[1], f"{ext_dir}/bg.js", b"// script")
    # The file the path names on the evidence exists
    write_file(roots[1], "Users/A/AppData/escaped.js", b"// outside")
    add_to_file_list(evidence_db, case_context.evidence_id, f"/{ext_dir}/manifest.json", 1)

    output_dir, callbacks, result = _extract(tmp_path, roots, evidence_db, case_context)

    written = [p for p in tmp_path.rglob("escaped.js") if roots[1] not in p.parents]
    assert written == []
    (ext,) = result["extensions"]
    assert [s["relative_path"] for s in ext["extracted_scripts"]] == ["bg.js"]

    assert result["status"] == "partial"
    refused = [f for f in result["files"] if f.get("copy_status") == "error"]
    assert len(refused) == 1
    assert refused[0]["source_path"] == f"{ext_dir}/{escape}"
    assert refused[0]["partition_index"] == 1
    assert any("leaves the output folder" in note for note in result["notes"])


def test_ingestion_keeps_records_that_differ_by_partition_only(tmp_path, evidence_db, case_context):
    """An older manifest.json with the same extension twice, on two partitions."""
    ext = {
        "browser": "chrome",
        "profile": "Default",
        "extension_id": EXT_ID,
        "version": VERSION,
        "name": "Extension",
        "source_path": f"/{_profile_dir()}/Extensions/{EXT_ID}/{VERSION}/manifest.json",
    }
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "manifest.json").write_text(json.dumps({
        "run_id": "20261201T000000_abcdef12",
        "status": "ok",
        "extensions": [
            dict(ext, partition_index=1),
            dict(ext, partition_index=2),
            dict(ext, partition_index=2),
        ],
    }))

    result = ChromiumExtensionsExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        _config(evidence_db, case_context), mock_callbacks(),
    ).counts

    assert result["extensions"] == 2
    partitions = [
        row[0] for row in evidence_db.execute(
            "SELECT partition_index FROM browser_extensions WHERE evidence_id = ?"
            " ORDER BY partition_index",
            (case_context.evidence_id,),
        )
    ]
    assert partitions == [1, 2]


def test_record_browser_files_keeps_rows_that_differ_by_partition_only(evidence_db, case_context):
    entry = {
        "logical_path": "/Users/A/AppData/Local/Google/Chrome/User Data/Default/History",
        "local_filename": "chrome_Default_History",
        "sha256": "0" * 64,
    }
    manifest = {"files": [
        dict(entry, partition_index=1),
        dict(entry, partition_index=2),
        dict(entry, partition_index=2),
    ]}

    count = record_browser_files(
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        run_id="run-115",
        extractor_name="test_extractor",
        extractor_version="1.0",
        manifest_data=manifest,
        callbacks=mock_callbacks(),
    )

    assert count == 2
    partitions = [
        row[0] for row in evidence_db.execute(
            "SELECT partition_index FROM extracted_files WHERE run_id = 'run-115'"
            " ORDER BY partition_index"
        )
    ]
    assert partitions == [1, 2]


def test_claim_name_adds_a_suffix_for_a_used_name():
    used: set[str] = set()
    assert claim_name("chrome_Default_p1_00000000", used, "_Preferences.json") == (
        "chrome_Default_p1_00000000_Preferences.json"
    )
    assert claim_name("chrome_Default_p1_00000000", used, "_Preferences.json") == (
        "chrome_Default_p1_00000000_2_Preferences.json"
    )
    assert claim_name("chrome_Default_p1_00000000", used, "_Preferences.json") == (
        "chrome_Default_p1_00000000_3_Preferences.json"
    )
    assert claim_name("name", None) == "name"


class _PatternWithoutLeadingSlashFS(PartitionFS):
    """Reads a pattern with a leading "/" like one without, as PyEwfTskFS does."""

    def iter_paths(self, glob_pattern: str):
        return super().iter_paths(glob_pattern.lstrip("/"))


def test_preferences_given_by_two_patterns_is_copied_once(tmp_path, monkeypatch, evidence_db, case_context):
    """The patterns ``Users/*`` and ``/Users/*`` give the same file on an E01."""
    roots = make_partition_roots(tmp_path, count=2)
    patch_open_ewf_partition(monkeypatch, roots, fs_class=_PatternWithoutLeadingSlashFS)
    _write_extension(evidence_db, case_context.evidence_id, roots[1], 1, "A", marker=1, prefs_state=0)

    output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    assert len(manifest["preferences_files"]) == 1
    assert len(list(output_dir.glob("*_Preferences.json"))) == 1
    (ext,) = manifest["extensions"]
    assert ext["enabled"] == 0
    assert manifest["status"] == "ok"


def _write_manifest_with_scripts(conn, evidence_id, root, scripts, files):
    """An extension of user A on partition 1 with the given content scripts."""
    ext_dir = f"{_profile_dir('A')}/Extensions/{EXT_ID}/{VERSION}"
    manifest = {
        "name": "Extension",
        "version": "1.0",
        "manifest_version": 3,
        "background": {"service_worker": "bg.js"},
        "content_scripts": [{"js": scripts}],
    }
    write_file(root, f"{ext_dir}/manifest.json", json.dumps(manifest).encode())
    write_file(root, f"{ext_dir}/bg.js", b"// background")
    for name, content in files.items():
        write_file(root, f"{ext_dir}/{name}", content)
    add_to_file_list(conn, evidence_id, f"/{ext_dir}/manifest.json", 1)
    return ext_dir


def test_script_path_with_leading_slash_is_read_in_the_extension(tmp_path, roots, evidence_db, case_context):
    """Chrome reads "/js/content.js" relative to the extension folder."""
    _write_manifest_with_scripts(
        evidence_db, case_context.evidence_id, roots[1], ["/js/content.js"],
        {"js/content.js": b"// content"},
    )

    output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    (ext,) = manifest["extensions"]
    scripts = {s["relative_path"]: s for s in ext["extracted_scripts"]}
    assert set(scripts) == {"bg.js", "/js/content.js"}
    folder = (output_dir / ext["file_path"]).parent
    assert output_dir / scripts["/js/content.js"]["local_path"] == folder / "js" / "content.js"
    assert (folder / "js" / "content.js").read_bytes() == b"// content"
    assert manifest["status"] == "ok"


def test_invalid_script_entries_do_not_drop_the_extension(tmp_path, roots, evidence_db, case_context):
    """A NUL character is refused; values that are not text are ignored."""
    ext_dir = _write_manifest_with_scripts(
        evidence_db, case_context.evidence_id, roots[1],
        ["a.js", "b\u0000.js", 5, {"x": 1}, None],
        {"a.js": b"// a"},
    )

    _, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    (ext,) = manifest["extensions"]
    assert sorted(s["relative_path"] for s in ext["extracted_scripts"]) == ["a.js", "bg.js"]
    refused = [f for f in manifest["files"] if f.get("copy_status") == "error"]
    assert [f["source_path"] for f in refused] == [f"{ext_dir}/b\u0000.js"]
    assert manifest["status"] == "partial"


def test_script_paths_with_the_same_output_file_do_not_overwrite(tmp_path, roots, evidence_db, case_context):
    """Paths that give one output name keep their own copies, also manifest.json."""
    files = {"a:b.js": b"// colon", "a|b.js": b"// pipe", "MANIFEST.JSON": b"// upper"}
    _write_manifest_with_scripts(
        evidence_db, case_context.evidence_id, roots[1], sorted(files), files,
    )

    output_dir, _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    (ext,) = manifest["extensions"]
    folder = (output_dir / ext["file_path"]).parent
    # The copied manifest keeps its own content
    content = (roots[1] / ext["source_path"]).read_bytes()
    assert (output_dir / ext["file_path"]).read_bytes() == content
    assert ext["sha256"] == hashlib.sha256(content).hexdigest()

    scripts = {s["relative_path"]: (output_dir / s["local_path"]) for s in ext["extracted_scripts"]}
    local_paths = [scripts[name] for name in files]
    assert len({str(path).casefold() for path in local_paths}) == 3
    assert all(path.parent == folder for path in local_paths)
    for name, content in files.items():
        assert scripts[name].read_bytes() == content
    assert manifest["status"] == "ok"


def test_claim_name_compares_names_as_a_windows_file_system():
    used: set[str] = set()
    first = claim_name("chrome_Default_p1_00000000_abc_1.0", used)
    assert claim_name("CHROME_default_p1_00000000_ABC_1.0", used) == "CHROME_default_p1_00000000_ABC_1.0_2"
    assert claim_name("chrome_Default_p1_00000000_abc_1.0.", used) == "chrome_Default_p1_00000000_abc_1.0._2"
    assert first == "chrome_Default_p1_00000000_abc_1.0"


def test_safe_version_accepts_values_that_are_not_text():
    assert safe_version(3) == "3"
    assert safe_version(None) == "unknown"
    assert safe_version("../../x") == ".._.._x"


def test_name_key_compares_each_part_of_a_path():
    from extractors.browser.chromium.extensions._output_names import name_key

    assert name_key("Dir./A.JS") == name_key("dir/a.js")
    assert name_key("dir/a.js") != name_key("dir_2/a.js")
