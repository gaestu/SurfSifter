"""
A registry hive or an ESE database in a dirty state is reported (issue #176).

A hive whose two sequence numbers differ and an ESE database that was not
shut down cleanly have their last changes only in the transaction logs,
which are not applied. The extractors that copy such a file record its state
in the manifest and warn at the extraction; the extractors that read the
copy warn at the ingestion and write a row into ``extraction_warnings`` (the
warnings of the Audit tab). The run ends ``ok`` / ``success``: the file was
read in full.

- extraction: Registry Reader, Typed URLs, DPAPI Decrypt, IE/Edge WebCache,
  Edge Legacy Container, run on a folder with a file list;
- ingestion: the same and the readers of the WebCache copy (IE History, IE
  Cookies, IE Downloads, IE Cache Metadata, IE DOM Storage), run on the
  outputs of ``tests/extractors/reingest_fixtures``. Their manifests have no
  state, as those of a run of an earlier version: the state is read from
  the copy.

The helper itself: ``tests/extractors/_shared/test_transaction_state.py``.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, List, Tuple

import pytest

from core.evidence_fs import MountedFS
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import extractor_module, registry
from tests.extractors.reingest_fixtures.ie_legacy import FakeWebCacheReader, webcache_run
from tests.fixtures.file_list_discovery import add_to_file_list, write_file
from tests.fixtures.transaction_headers import ese_header, hive_header

HIVE = "hive"
DATABASE = "database"

MS_LOCAL = "Users/alice/AppData/Local/Microsoft"
EDGE_LEGACY = "Users/alice/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe/AC/MicrosoftEdge"
MASTER_KEY = (
    "Users/alice/AppData/Roaming/Microsoft/Protect/S-1-5-21-1111111111-2222222222-3333333333-1001/"
    "01234567-89ab-cdef-0123-456789abcdef"
)

# What the warning of each kind says
DIRTY_WORDS = {HIVE: "is in a dirty state", DATABASE: "was not shut down cleanly"}
HEADERS = {
    HIVE: {"dirty": hive_header(42, 41), "clean": hive_header(41, 41), "no header": b"content"},
    DATABASE: {"dirty": ese_header(2), "clean": ese_header(3), "no header": b"content"},
}
STATES = {"dirty": "dirty", "clean": "clean", "no header": "unknown"}


class Callbacks:
    """Extractor callbacks that keep the log and the errors."""

    def __init__(self) -> None:
        self.logs: List[Tuple[str, str]] = []
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs):
        pass

    def on_progress(self, *args, **kwargs):
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append(f"{error} {details}")

    def is_cancelled(self):
        return False

    def warnings_with(self, words: str) -> List[str]:
        return [message for level, message in self.logs if level == "warning" and words in message]


@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(
        case_context.evidence_id, case_context.evidence_label
    )
    try:
        yield conn
    finally:
        conn.close()


# ================================================================ extraction
@dataclass(frozen=True)
class Copy:
    """An extractor, the file whose state is looked at, and the other files of its run."""

    name: str
    subject: str
    kind: str
    # Other files of the run: (path, content)
    others: Tuple[Tuple[str, bytes], ...] = ()


COPIES = [
    Copy("system_registry", "Windows/System32/config/SOFTWARE", HIVE,
         others=(("Users/alice/NTUSER.DAT", hive_header(9, 9)),)),
    Copy("ie_typed_urls", "Users/alice/NTUSER.DAT", HIVE),
    Copy("system_dpapi_decrypt", "Windows/System32/config/SYSTEM", HIVE,
         others=((MASTER_KEY, b"master key"),
                 ("Users/alice/AppData/Local/Google/Chrome/User Data/Local State", b"{}"))),
    Copy("ie_webcache", f"{MS_LOCAL}/Windows/WebCache/WebCacheV01.dat", DATABASE,
         others=((f"{MS_LOCAL}/Windows/WebCache/V01.log", b"log"),)),
    Copy("edge_legacy_container", f"{EDGE_LEGACY}/History/container.dat", DATABASE),
]


def entries_of(manifest: dict) -> List[dict]:
    return [
        entry
        for key in ("files", "extracted_hives")
        for entry in manifest.get(key) or []
        if isinstance(entry, dict)
    ]


def entry_of(manifest: dict, path: str) -> dict:
    name = path.rsplit("/", 1)[-1]
    found = [
        entry for entry in entries_of(manifest)
        if str(entry.get("logical_path") or entry.get("original_path") or "").endswith("/" + name)
        or str(entry.get("logical_path") or entry.get("original_path") or "") == name
    ]
    assert len(found) == 1, f"{len(found)} manifest entries of {name}"
    return found[0]


@pytest.fixture
def extract(extractor_registry, case_context, evidence_conn, tmp_path):
    """Run the extraction of ``copy`` on a folder whose subject has ``content``."""

    def _extract(copy: Copy, content: bytes):
        root = tmp_path / "evidence"
        root.mkdir()
        for path, file_content in ((copy.subject, content), *copy.others):
            write_file(root, path, file_content)
            # A folder is one filesystem: its rows have no partition number
            add_to_file_list(evidence_conn, case_context.evidence_id, path, None)
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_conn,
        }
        output_dir = tmp_path / "output" / copy.name
        callbacks = Callbacks()
        returned = extractor_registry.get(copy.name).run_extraction(
            MountedFS(root), output_dir, config, callbacks
        )
        manifest = json.loads((output_dir / "manifest.json").read_text())
        return returned, manifest, callbacks

    return _extract


@pytest.mark.parametrize("copy", COPIES, ids=[copy.name for copy in COPIES])
def test_extraction_of_a_dirty_file_says_so_and_ends_ok(copy, extract):
    returned, manifest, callbacks = extract(copy, HEADERS[copy.kind]["dirty"])

    assert returned
    assert callbacks.errors == []
    # The file was read in full: not partial
    assert manifest["status"] == "ok"
    entry = entry_of(manifest, copy.subject)
    assert entry["copy_status"] == "ok"
    assert entry["transaction_state"]["state"] == "dirty"

    name = copy.subject.rsplit("/", 1)[-1]
    warnings = callbacks.warnings_with(DIRTY_WORDS[copy.kind])
    assert len(warnings) == 1
    assert name in warnings[0]
    notes = [note for note in manifest["notes"] if DIRTY_WORDS[copy.kind] in note]
    assert len(notes) == 1
    assert copy.subject in notes[0]


@pytest.mark.parametrize("content", ["clean", "no header"])
@pytest.mark.parametrize("copy", COPIES, ids=[copy.name for copy in COPIES])
def test_extraction_of_a_file_that_is_not_dirty_gives_no_warning(copy, content, extract):
    returned, manifest, callbacks = extract(copy, HEADERS[copy.kind][content])

    assert returned
    assert manifest["status"] == "ok"
    assert entry_of(manifest, copy.subject)["transaction_state"]["state"] == STATES[content]
    assert callbacks.warnings_with(DIRTY_WORDS[copy.kind]) == []
    assert [note for note in manifest["notes"] if DIRTY_WORDS[copy.kind] in note] == []


def test_registry_reader_records_the_state_of_every_hive(extract):
    """One dirty hive beside a clean one: each has its own state, one warning."""
    copy = COPIES[0]
    _returned, manifest, callbacks = extract(copy, HEADERS[HIVE]["dirty"])

    assert entry_of(manifest, "Windows/System32/config/SOFTWARE")["transaction_state"] == {
        "state": "dirty", "primary_sequence": 42, "secondary_sequence": 41, "checksum_valid": True,
    }
    assert entry_of(manifest, "Users/alice/NTUSER.DAT")["transaction_state"] == {
        "state": "clean", "primary_sequence": 9, "secondary_sequence": 9, "checksum_valid": True,
    }
    assert len(callbacks.warnings_with(DIRTY_WORDS[HIVE])) == 1


def test_dpapi_decrypt_records_the_state_with_the_hive_of_the_partition(extract):
    """The pipeline reads the hives from ``partitions``: the state is there too."""
    copy = next(copy for copy in COPIES if copy.name == "system_dpapi_decrypt")
    _returned, manifest, _callbacks = extract(copy, HEADERS[HIVE]["dirty"])

    [partition] = manifest["partitions"]
    assert partition["hives"]["SYSTEM"]["transaction_state"]["state"] == "dirty"
    # Only a hive has a state
    others = [entry for entry in manifest["files"] if entry["artifact_type"] != "Registry Hive"]
    assert others and all("transaction_state" not in entry for entry in others)


def test_webcache_records_the_state_of_the_database_not_of_its_logs(extract):
    copy = next(copy for copy in COPIES if copy.name == "ie_webcache")
    _returned, manifest, _callbacks = extract(copy, HEADERS[DATABASE]["dirty"])

    database = entry_of(manifest, copy.subject)
    assert database["transaction_state"] == {
        "state": "dirty", "database_state": 2, "database_state_name": "dirty shutdown",
    }
    logs = [entry for entry in manifest["files"] if entry.get("file_type") == "log"]
    assert logs and all("transaction_state" not in entry for entry in logs)


# ================================================================ ingestion
def _named(*paths: str) -> Callable[[Path], List[str]]:
    return lambda output_dir: list(paths)


def _dpapi_security_hive(output_dir: Path) -> List[str]:
    """The SECURITY hive of the first partition (the stand-in of the DPAPI
    functions takes any content for it)."""
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return [manifest["partitions"][0]["hives"]["SECURITY"]["local_path"]]


@dataclass(frozen=True)
class Read:
    """An extractor of the re-ingestion fixtures and the copies it reads."""

    name: str
    kind: str
    # The copies that get the header, as paths below the output folder
    copies: Callable[[Path], List[str]]
    # ``source_file`` of the warnings a dirty header gives
    source_files: Tuple[str, ...]


WEBCACHE_SOURCE = "C:/Users/alice/AppData/WebCacheV01.dat"

READS = [
    # The same hive path on two partitions
    Read("system_registry", HIVE, _named("hives/p1_SOFTWARE", "hives/p2_SOFTWARE"),
         ("/Windows/System32/config/SOFTWARE", "/Windows/System32/config/SOFTWARE")),
    Read("ie_typed_urls", HIVE, _named("NTUSER.DAT"), ("C:/Users/alice/AppData/NTUSER.DAT",)),
    Read("system_dpapi_decrypt", HIVE, _dpapi_security_hive, ("/Windows/System32/config/SECURITY",)),
    Read("edge_legacy_container", DATABASE, _named("history.container.dat", "cookies.container.dat"),
         ("C:/Users/alice/AppData/cookies.container.dat", "C:/Users/alice/AppData/history.container.dat")),
    Read("ie_history", DATABASE, _named("WebCacheV01.dat"), (WEBCACHE_SOURCE,)),
    Read("ie_cookies", DATABASE, _named("WebCacheV01.dat"), (WEBCACHE_SOURCE,)),
    Read("ie_downloads", DATABASE, _named("WebCacheV01.dat"), (WEBCACHE_SOURCE,)),
    Read("ie_cache_metadata", DATABASE, _named("WebCacheV01.dat"), (WEBCACHE_SOURCE,)),
]
READ_IDS = [read.name for read in READS]

CATEGORY = {HIVE: "registry", DATABASE: "database"}


def warning_rows(conn, extractor_name: str) -> List[tuple]:
    rows = conn.execute(
        "SELECT source_file, warning_type, severity, category, run_id FROM extraction_warnings "
        "WHERE extractor_name = ? ORDER BY source_file, id",
        (extractor_name,),
    ).fetchall()
    return [tuple(row) for row in rows]


@pytest.fixture
def ingest(case_context, evidence_conn, tmp_path, monkeypatch):
    """Build the fixture output of ``read``, give its copies ``content`` and
    return a function that ingests it."""

    def _prepare(read: Read, content: str):
        output_dir = tmp_path / "output"
        output_dir.mkdir()
        extra = FIXTURES[read.name].build(output_dir, monkeypatch) or {}
        if extra.get("prepare"):
            extra["prepare"](evidence_conn)
        # The output of a run of an earlier version: no state in the manifest
        assert "transaction_state" not in (output_dir / "manifest.json").read_text()
        for relative in read.copies(output_dir):
            (output_dir / relative).write_bytes(HEADERS[read.kind][content])

        def _ingest():
            callbacks = Callbacks()
            config = {
                "evidence_label": case_context.evidence_label,
                "evidence_id": case_context.evidence_id,
                **extra.get("config", {}),
            }
            result = type(registry().get(read.name))().run_ingestion(
                output_dir, evidence_conn, case_context.evidence_id, config, callbacks
            )
            return result, callbacks

        return _ingest

    return _prepare


@pytest.mark.parametrize("read", READS, ids=READ_IDS)
def test_ingestion_of_a_dirty_copy_warns_and_ends_success(read, ingest, evidence_conn):
    run = ingest(read, "dirty")

    result, callbacks = run()

    assert callbacks.errors == []
    # The copy was read in full: not partial
    assert result.status == "success", result
    rows = warning_rows(evidence_conn, read.name)
    assert [row[:4] for row in rows] == [
        (source, "transaction_log_not_applied", "warning", CATEGORY[read.kind])
        for source in read.source_files
    ]
    warnings = callbacks.warnings_with(DIRTY_WORDS[read.kind])
    assert len(warnings) == len(read.source_files)
    for source in read.source_files:
        assert any(source in warning for warning in warnings)
    # The rows the ingestion is there for were written
    for table in FIXTURES[read.name].main_tables:
        assert evidence_conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0] > 0, table


@pytest.mark.parametrize("read", READS, ids=READ_IDS)
def test_ingesting_a_dirty_copy_again_does_not_double_the_warning(read, ingest, evidence_conn):
    run = ingest(read, "dirty")
    run()
    first = warning_rows(evidence_conn, read.name)

    result, callbacks = run()

    assert callbacks.errors == []
    assert result.status == "success", result
    assert warning_rows(evidence_conn, read.name) == first
    assert len(first) == len(read.source_files)


@pytest.mark.parametrize("content", ["clean", "no header"])
@pytest.mark.parametrize("read", READS, ids=READ_IDS)
def test_ingestion_of_a_copy_that_is_not_dirty_gives_no_warning(read, content, ingest, evidence_conn):
    result, callbacks = ingest(read, content)()

    assert callbacks.errors == []
    assert result.status == "success", result
    assert warning_rows(evidence_conn, read.name) == []
    assert callbacks.warnings_with(DIRTY_WORDS[read.kind]) == []


def test_a_copy_that_became_clean_loses_its_warning(ingest, evidence_conn, tmp_path):
    """The warnings are those of the latest ingestion (the frame replaces the
    extractor's earlier rows)."""
    read = next(read for read in READS if read.name == "ie_typed_urls")
    run = ingest(read, "dirty")
    run()
    assert len(warning_rows(evidence_conn, read.name)) == 1

    (tmp_path / "output" / "NTUSER.DAT").write_bytes(HEADERS[HIVE]["clean"])
    result, _callbacks = run()

    assert result.status == "success"
    assert warning_rows(evidence_conn, read.name) == []


def test_registry_reader_warns_once_per_hive_not_once_per_rule(ingest, evidence_conn):
    """Several rules read the same hive: one warning and one row per hive."""
    read = READS[0]
    _result, callbacks = ingest(read, "dirty")()

    partitions = sorted(
        json.loads(row[0])["partition_index"]
        for row in evidence_conn.execute(
            "SELECT context_json FROM extraction_warnings WHERE extractor_name = ?", (read.name,)
        )
    )
    assert partitions == [1, 2]
    warnings = callbacks.warnings_with(DIRTY_WORDS[HIVE])
    assert len(warnings) == 2
    assert "(partition 1)" in warnings[0] and "(partition 2)" in warnings[1]


def test_a_file_that_fails_while_it_is_read_keeps_its_warning(ingest, evidence_conn, monkeypatch):
    """The warning is written before the unit of the file: the rows of a file
    that fails are taken back, the word that it was dirty stays."""
    read = next(read for read in READS if read.name == "ie_history")
    run = ingest(read, "dirty")

    class FailingReader(FakeWebCacheReader):
        def read_table(self, name, **kwargs):
            raise RuntimeError("page cannot be read")

    monkeypatch.setattr(extractor_module(read.name), "WebCacheReader", FailingReader)
    result, callbacks = run()

    assert result.status != "success", result
    assert evidence_conn.execute("SELECT COUNT(*) FROM browser_history").fetchone()[0] == 0
    assert [row[:2] for row in warning_rows(evidence_conn, read.name)] == [
        (WEBCACHE_SOURCE, "transaction_log_not_applied")
    ]
    assert len(callbacks.warnings_with(DIRTY_WORDS[DATABASE])) == 1


def test_edge_container_that_is_not_read_is_not_reported_at_the_ingestion(ingest, evidence_conn, tmp_path):
    """A cache container is copied and not read: its state is in the manifest
    of the extraction, the ingestion says nothing about it."""
    read = next(read for read in READS if read.name == "edge_legacy_container")
    run = ingest(read, "clean")
    output_dir = tmp_path / "output"
    manifest = json.loads((output_dir / "manifest.json").read_text())
    for container_type in ("cache", "another"):
        entry = dict(manifest["files"][0])
        name = f"{container_type}.container.dat"
        (output_dir / name).write_bytes(HEADERS[DATABASE]["dirty"])
        for key in ("extracted_path", "logical_path"):
            entry[key] = str(entry[key]).replace("history.container.dat", name)
        entry["container_type"] = container_type
        manifest["files"].append(entry)
    (output_dir / "manifest.json").write_text(json.dumps(manifest))

    result, callbacks = run()

    assert callbacks.errors == []
    assert result.status == "success", result
    assert warning_rows(evidence_conn, read.name) == []
    assert callbacks.warnings_with(DIRTY_WORDS[DATABASE]) == []


def test_dpapi_decrypt_reports_only_the_hives_it_reads(ingest, evidence_conn, tmp_path):
    """Without a boot key from the SYSTEM hive the SAM and the SECURITY hive
    are not read: only the SYSTEM hive is reported."""
    read = next(read for read in READS if read.name == "system_dpapi_decrypt")
    run = ingest(read, "dirty")
    output_dir = tmp_path / "output"
    hives = json.loads((output_dir / "manifest.json").read_text())["partitions"][0]["hives"]
    # A header alone is no SYSTEM hive for the stand-in: no boot key
    for name in ("SYSTEM", "SAM"):
        (output_dir / hives[name]["local_path"]).write_bytes(HEADERS[HIVE]["dirty"])

    _result, callbacks = run()

    assert [row[:2] for row in warning_rows(evidence_conn, read.name)] == [
        ("/Windows/System32/config/SYSTEM", "transaction_log_not_applied")
    ]
    [warning] = callbacks.warnings_with(DIRTY_WORDS[HIVE])
    assert "/Windows/System32/config/SYSTEM" in warning


@pytest.mark.parametrize(
    "module, function, extractor",
    [
        ("extractors.system.registry.ingestion", "run_registry_ingestion", "system_registry"),
        ("extractors.system.dpapi_decrypt._pipeline", "run_dpapi_pipeline", "system_dpapi_decrypt"),
    ],
)
def test_the_name_an_ingestion_function_writes_by_default_is_that_of_its_extractor(
    module, function, extractor, extractor_registry
):
    """The warnings are replaced by extractor name: the default of the
    function and the name of the registered extractor are the same."""
    import importlib
    import inspect

    default = inspect.signature(getattr(importlib.import_module(module), function)).parameters[
        "extractor_name"
    ].default
    assert default == extractor_registry.get(extractor).metadata.name == extractor


def test_dom_storage_reports_a_dirty_webcache(case_context, evidence_conn, tmp_path, monkeypatch):
    """IE DOM Storage reads the DOMStore containers of the WebCache copy too."""
    output_dir = tmp_path / "ie_dom_storage"
    output_dir.mkdir()
    FIXTURES["ie_dom_storage"].build(output_dir, monkeypatch)
    webcache_dir = tmp_path / "ie_webcache"
    webcache_dir.mkdir()
    webcache_run(webcache_dir)
    (webcache_dir / "WebCacheV01.dat").write_bytes(HEADERS[DATABASE]["dirty"])
    module = extractor_module("ie_dom_storage")
    monkeypatch.setattr(module, "WebCacheReader", FakeWebCacheReader)
    monkeypatch.setattr(module, "check_ese_available", lambda: (True, "stand-in"))

    def run():
        callbacks = Callbacks()
        config = {"evidence_label": case_context.evidence_label, "evidence_id": case_context.evidence_id}
        result = type(registry().get("ie_dom_storage"))().run_ingestion(
            output_dir, evidence_conn, case_context.evidence_id, config, callbacks
        )
        return result, callbacks

    result, callbacks = run()

    assert callbacks.errors == []
    assert result.status == "success", result
    expected = [(WEBCACHE_SOURCE, "transaction_log_not_applied", "warning", "database")]
    assert [row[:4] for row in warning_rows(evidence_conn, "ie_dom_storage")] == expected
    assert len(callbacks.warnings_with(DIRTY_WORDS[DATABASE])) == 1

    run()
    assert [row[:4] for row in warning_rows(evidence_conn, "ie_dom_storage")] == expected
