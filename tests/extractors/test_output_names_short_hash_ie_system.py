"""IE / Edge Legacy and Jump List copies whose name holds a short hash (S8, finding 29).

The output name of these copies holds partition, user, file name and the
first eight hex characters of a SHA-256 of the evidence path. Two evidence
paths with the same eight characters are found in about 2^16 tries: before,
the second copy replaced the first and both manifest entries named one file.
Now the names of a run are reserved (``core.output_paths.OutputNames``): a
second source that would get a name already given gets a numbered one.

For every extractor:

- two sources that would get the same name keep two copies, each with its
  own content, and the manifest names both with their own hash;
- an ordinary path gets the output name it had before.

WebCache also copies the log and checkpoint files of each database: they
are named after the name the database got, so the files of two databases
are never mixed and never replace each other.

IE INetCookies, IE DOM Storage and Edge Legacy Reading List are tested in
``tests/extractors/test_output_names_from_evidence.py``.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks, write_file
from tests.fixtures.short_hash_collisions import colliding_paths, short_hash


@pytest.fixture
def run_listed(extractor_registry, case_context, tmp_path):
    """Run an extractor on directory evidence that holds and lists the given files."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)

    def _run(name: str, files: dict[str, bytes], listed: list[str] | None = None):
        root = tmp_path / "evidence"
        for rel_path, content in files.items():
            write_file(root, rel_path, content)
        for rel_path in files if listed is None else listed:
            add_to_file_list(conn, case_context.evidence_id, rel_path, None)
        output_dir = tmp_path / "output" / name
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": conn,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "db_manager": case_context.manager,
        }
        extractor_registry.get(name).run_extraction(MountedFS(root), output_dir, config, mock_callbacks())
        return json.loads((output_dir / "manifest.json").read_text()), output_dir

    try:
        yield _run
    finally:
        conn.close()


def copy_of(entry: dict, output_dir: Path) -> Path:
    """The file a manifest entry names (some record it relative to the output folder)."""
    path = Path(entry["extracted_path"])
    return path if path.is_absolute() else output_dir / path


def assert_own_copies(entries: list[dict], contents: dict[str, bytes], output_dir: Path) -> None:
    """Every source has its own file, with its content and the hash the manifest records."""
    by_source = {entry["logical_path"]: entry for entry in entries}
    assert sorted(by_source) == sorted(contents)
    copies = [copy_of(by_source[source], output_dir) for source in contents]
    assert len({str(path).lower() for path in copies}) == len(contents)
    for source, content in contents.items():
        entry = by_source[source]
        assert entry["copy_status"] == "ok"
        copy = copy_of(entry, output_dir)
        assert copy.read_bytes() == content
        assert entry["sha256"] == hashlib.sha256(copy.read_bytes()).hexdigest()


# ------------------------------------------------ one copy per file, hash in the name
# name of the extractor: (evidence path with {n} above the user folder,
#                         output name of an ordinary path (the path with {n} removed),
#                         name a second source with the same name gets)
SINGLE = {
    "ie_classic_history": (
        "Old{n}/Users/alice/AppData/Local/Microsoft/Windows/History/History.IE5/index.dat",
        "p0_alice_013a940c_index.dat",
        "p0_alice_{hash}_index_2.dat",
    ),
    "edge_legacy_container": (
        "Old{n}/Users/alice/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe"
        "/AC/MicrosoftEdge/History/container.dat",
        "p0_alice_history_f58c2124_container.dat",
        "p0_alice_history_{hash}_container_2.dat",
    ),
    "ie_favorites": (
        "Old{n}/Users/alice/Favorites/Links/Example Site.url",
        "p0_alice_Links_a79f9d14_Example Site.url",
        "p0_alice_Links_{hash}_Example Site_2.url",
    ),
    "ie_tab_recovery": (
        "Old{n}/Users/alice/AppData/Local/Microsoft/Internet Explorer/Recovery/Active"
        "/{0A1B2C3D-0000-1111-2222-333344445555}.dat",
        "p0_alice_active_b274f223_{0A1B2C3D-0000-1111-2222-333344445555}.dat",
        "p0_alice_active_{hash}_{0A1B2C3D-0000-1111-2222-333344445555}_2.dat",
    ),
    "ie_typed_urls": (
        "Old{n}/Users/alice/NTUSER.DAT",
        "p0_alice_c85a3386_NTUSER.DAT",
        "p0_alice_{hash}_NTUSER_2.DAT",
    ),
    "system_jump_lists": (
        "Old{n}/Users/alice/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations"
        "/5d696d521de238c3.automaticDestinations-ms",
        "p0_alice_e8b86529_5d696d521de238c3.automaticDestinations-ms",
        "p0_alice_{hash}_5d696d521de238c3.automaticDestinations-ms_2",
    ),
}


def ordinary_path(template: str) -> str:
    return template.replace("Old{n}/", "")


class TestSingleFileCopies:
    @pytest.mark.parametrize("name", sorted(SINGLE))
    def test_same_short_hash_gives_two_copies(self, name, run_listed):
        first, second = colliding_paths(SINGLE[name][0])
        assert short_hash(first) == short_hash(second)
        contents = {first: b"first source", second: b"second source"}

        manifest, output_dir = run_listed(name, contents)

        entries = [entry for entry in manifest["files"] if entry.get("copy_status") == "ok"]
        assert_own_copies(entries, contents, output_dir)
        names = sorted(copy_of(entry, output_dir).name for entry in entries)
        hashed = SINGLE[name][2].replace("{hash}", short_hash(first))
        assert hashed in names

    @pytest.mark.parametrize("name", sorted(SINGLE))
    def test_ordinary_path_keeps_its_name(self, name, run_listed):
        source = ordinary_path(SINGLE[name][0])

        manifest, output_dir = run_listed(name, {source: b"content"})

        (entry,) = manifest["files"]
        assert copy_of(entry, output_dir).name == SINGLE[name][1]
        assert copy_of(entry, output_dir).read_bytes() == b"content"
        assert sorted(p.name for p in output_dir.iterdir()) == sorted(["manifest.json", SINGLE[name][1]])


# ---------------------------------------------------------- WebCache and its logs
WEBCACHE = "Old{n}/Users/alice/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat"
LOGS = ("V01.log", "V01.chk")


def webcache_files(db_path: str, label: str) -> dict[str, bytes]:
    folder = db_path.rsplit("/", 1)[0]
    files = {db_path: f"database {label}".encode()}
    for log in LOGS:
        files[f"{folder}/{log}"] = f"{log} of {label}".encode()
    return files


class TestWebCache:
    def test_same_short_hash_keeps_databases_and_logs_apart(self, run_listed):
        first, second = colliding_paths(WEBCACHE)
        assert short_hash(first) == short_hash(second)
        contents = {**webcache_files(first, "first"), **webcache_files(second, "second")}

        # The databases and their logs are in the file list (#163)
        manifest, output_dir = run_listed("ie_webcache", contents)

        entries = manifest["files"]
        assert_own_copies(entries, contents, output_dir)

        # The database that got the name first keeps the names of before;
        # the other one and its logs are named after its numbered name
        prefix = f"p0_alice_{short_hash(first)}_"
        by_source = {entry["logical_path"]: copy_of(entry, output_dir).name for entry in entries}
        plain = next(db for db in (first, second) if by_source[db] == f"{prefix}WebCacheV01.dat")
        numbered = second if plain == first else first
        assert by_source[numbered] == f"{prefix}WebCacheV01_2.dat"
        for log in LOGS:
            assert by_source[f"{plain.rsplit('/', 1)[0]}/{log}"] == f"{prefix}{log}"
            assert by_source[f"{numbered.rsplit('/', 1)[0]}/{log}"] == f"{prefix}WebCacheV01_2_{log}"
        assert sorted(p.name for p in output_dir.iterdir()) == sorted(["manifest.json", *by_source.values()])

    def test_ordinary_path_keeps_its_names(self, run_listed):
        source = ordinary_path(WEBCACHE)
        contents = webcache_files(source, "only")

        manifest, output_dir = run_listed("ie_webcache", contents)

        names = sorted(copy_of(entry, output_dir).name for entry in manifest["files"])
        assert names == [
            "p0_alice_dc32089a_V01.chk",
            "p0_alice_dc32089a_V01.log",
            "p0_alice_dc32089a_WebCacheV01.dat",
        ]
        assert_own_copies(manifest["files"], contents, output_dir)
