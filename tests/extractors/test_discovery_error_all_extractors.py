"""An unexpected error in discovery ends the run with an error (issue #153).

Every registered extractor that finds its files through the file list is run
twice into one output folder:

1. an earlier good run: the file list has no match, the run writes its
   manifest, and its output is reused (``has_reusable_output``);
2. this run: a query of the file list raises ``KeyError``, an error of the
   program and not a ``FileListError`` (``every-query``: the first query,
   the check for a file list; ``search``: the queries after it).

This run must end like a run whose file list cannot be used: ``False``, a
manifest of this run with status ``error`` and the reason, the reason once
through ``on_error`` (the evidence log) and without a traceback, the
traceback in the application log (``exc_info``), the statistics run not left
``running``. The output of the earlier run must not be offered as the output
of this run. The exception used to leave ``run_extraction``: no manifest, the
statistics run still ``running``, and the earlier run's ``manifest.json``
with ``ok`` taken for this run.

The injection is the connection of the run config, so an extractor added
later that uses the file list helpers is covered without a change here (it
is found by its source, ``tests/fixtures/file_list_discovery.py``). An
extractor that the injection does not reach fails: it needs an injection of
its own (``OWN_INJECTION``) or, without a discovery step, an entry in
``NO_DISCOVERY`` with the reason. ``test_every_extractor_is_run_or_exempt``
fails on a registered extractor that is in neither.

At the end, the run of the issue itself: Chromium Cookies, whose discovery
raises ``KeyError``, with the evidence log and the statistics of a case.
"""
from __future__ import annotations

import json
import logging
import shutil
from pathlib import Path

import pytest

from core.database import get_extractor_statistics_by_name
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import (
    has_reusable_output,
    last_run_manifest,
    unusable_run_status,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    file_list_extractor_names,
    mock_callbacks,
    write_file,
)

# The key a discovery looks up and does not find: KeyError('browser')
MISSING_KEY = "browser"

# Marks the manifest of the earlier good run
EARLIER_RUN = "earlier_good_run"
# Name of the earlier run's folder for extractors with one folder per run:
# older than any run id of this run (output_reuse._RUN_FOLDER_NAME)
EARLIER_RUN_FOLDER = "20000101T000000_earlier"

# Extractors that ignore the connection of the run config, with how the
# connection is given to them here
OWN_INJECTION = {
    "cache_firefox": "opens its own connection to the evidence database (_open_evidence_conn)",
    "filesystem_images": "takes its connection from the db_manager of the run config",
}

# Extractors whose output folder keeps the earlier run as the last run after
# a failed run, with the reason. The rest of the test holds for them.
EARLIER_RUN_STAYS_LAST = {
    "cache_firefox": (
        "a run that ends with an error writes only manifest.partial.json in its "
        "run folder (#97, #117), so an earlier run folder with a manifest.json "
        "stays the last run"
    ),
}

# Extractors without a discovery step, with the reason
NO_DISCOVERY = {
    "file_list": "generates the file list; it finds no files through it",
    "bulk_extractor": "runs bulk_extractor over the whole image; nothing is discovered",
    "browser_carver": "carves the whole image with an external tool; nothing is discovered",
    "foremost_carver": "carves the whole image with foremost; nothing is discovered",
    "scalpel": "carves the whole image with scalpel; nothing is discovered",
    "swiftbeaver": "runs SwiftBeaver over the whole image; nothing is discovered",
}

TESTED = sorted(set(file_list_extractor_names()) | set(OWN_INJECTION))

_COUNT_QUERY = "COUNT("

SCENARIOS = {
    # The first query of the file list, the check that there is one
    "every-query": lambda sql: True,
    # The check finds the file list; the search for the artifacts fails
    "search": lambda sql: _COUNT_QUERY not in sql.upper(),
}


def _discovery_bug() -> KeyError:
    return KeyError(MISSING_KEY)


@pytest.fixture
def collector():
    """The statistics collector of the application, without a database."""
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=None)
    yield collector
    StatisticsCollector.reset()


class _ConnManager:
    """Stands for the case's DatabaseManager: hands out one connection."""

    def __init__(self, conn) -> None:
        self._conn = conn

    def get_evidence_conn(self, evidence_id, evidence_label):  # noqa: ARG002
        return self._conn


def _run(name, extractor, fs, output_dir, conn, case_context, monkeypatch, callbacks, run_id):
    """Run the extraction with ``conn`` as the connection to the file list."""
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }
    if name == "cache_firefox":
        config["run_id"] = run_id
        monkeypatch.setattr(
            type(extractor), "_open_evidence_conn",
            lambda self, output_dir, config, callbacks: (  # noqa: ARG005
                None, conn, case_context.evidence_id, case_context.evidence_label,
            ),
        )
    elif name == "filesystem_images":
        config["db_manager"] = _ConnManager(conn)
    else:
        config["evidence_conn"] = conn
    return extractor.run_extraction(fs, output_dir, config, callbacks)


def _earlier_good_run(name, extractor, fs, output_dir, evidence_db, case_context, monkeypatch) -> None:
    """A run whose output is reused; its manifest is marked as the earlier run."""
    ok = _run(
        name, extractor, fs, output_dir, FileListFailure(evidence_db), case_context,
        monkeypatch, mock_callbacks(), "20000101_000000",
    )
    assert ok is not False, f"{name}: the earlier run failed"
    manifest_path = last_run_manifest(output_dir)
    assert manifest_path is not None, f"{name}: the earlier run wrote no manifest"
    if manifest_path.parent != output_dir:
        # A folder per run: the earlier one is older than this run's
        manifest_path = Path(shutil.move(manifest_path.parent, output_dir / EARLIER_RUN_FOLDER)) / manifest_path.name
    manifest = json.loads(manifest_path.read_text())
    manifest["status"] = "ok"
    manifest[EARLIER_RUN] = True
    manifest_path.write_text(json.dumps(manifest))
    assert has_reusable_output(extractor, output_dir), f"{name}: the earlier run is not reused"


def test_every_extractor_is_run_or_exempt(extractor_registry):
    """A registered extractor is run here, or it has no discovery step."""
    registered = {extractor.metadata.name: extractor for extractor in extractor_registry.get_all()}
    without_extraction = {name for name, extractor in registered.items() if not extractor.metadata.can_extract}

    missing = sorted(set(registered) - set(TESTED) - set(NO_DISCOVERY) - without_extraction)
    assert not missing, (
        f"not covered: {missing}. An extractor that finds files through the file list "
        "helpers is found by its source; one that ignores the connection of the run "
        "config needs an entry in OWN_INJECTION, one without a discovery step an "
        "entry in NO_DISCOVERY with the reason"
    )
    assert not set(NO_DISCOVERY) & set(TESTED), "an extractor with a discovery step is exempt"
    assert set(NO_DISCOVERY) <= set(registered)
    assert set(OWN_INJECTION) <= set(registered)
    assert set(EARLIER_RUN_STAYS_LAST) <= set(TESTED)


@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize("name", TESTED)
def test_unexpected_error_in_discovery_ends_the_run_with_error(
    name, scenario, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
    collector, caplog,
):
    extractor = extractor_registry.get(name)
    # A file list without a match for any extractor
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1, import_source="fls")
    root = tmp_path / "partition1"
    root.mkdir()
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)

    _earlier_good_run(name, extractor, fs, output_dir, evidence_db, case_context, monkeypatch)
    earlier_statistics = collector.get_stats(case_context.evidence_id, name)

    conn = FileListFailure(evidence_db, fail=SCENARIOS[scenario], exception=_discovery_bug)
    callbacks = mock_callbacks()
    with caplog.at_level(logging.ERROR):
        ok = _run(
            name, extractor, fs, output_dir, conn, case_context, monkeypatch, callbacks,
            "20260101_000000",
        )

    assert conn.raised, (
        f"{name}: the file list queries of its discovery did not raise; it needs an "
        "injection of its own (OWN_INJECTION) or an entry in NO_DISCOVERY"
    )
    assert ok is False

    # The reason, once, through on_error (the evidence log): one line without
    # a traceback
    callbacks.on_error.assert_called_once()
    reason = callbacks.on_error.call_args.args[1]
    assert repr(MISSING_KEY) in reason
    assert "\n" not in reason and "Traceback" not in reason

    # The traceback is in the application log (processing.log)
    with_traceback = [
        record for record in caplog.records
        if record.exc_info and any(record.exc_info[1] is error for error in conn.raised)
    ]
    assert with_traceback, f"{name}: no log record with the traceback of the error"
    assert not [record for record in caplog.records if "Traceback" in record.getMessage()]

    # A manifest of this run with status error and the reason
    if name in EARLIER_RUN_STAYS_LAST:
        partials = [path for path in output_dir.rglob("manifest.partial.json")
                    if path.parent.name != EARLIER_RUN_FOLDER]
        assert len(partials) == 1, partials
        manifest = json.loads(partials[0].read_text())
    else:
        manifest_path = last_run_manifest(output_dir)
        assert manifest_path is not None
        manifest = json.loads(manifest_path.read_text())
        assert not manifest.get(EARLIER_RUN), f"{name}: the earlier run's manifest is the last one"
    assert manifest["status"] == "error"
    assert reason in manifest["notes"]

    # The output is not reused, and not taken for the earlier run's
    if name not in EARLIER_RUN_STAYS_LAST:
        assert has_reusable_output(extractor, output_dir) is False
        assert unusable_run_status(output_dir) == "error"

    # The statistics run is not left running; a run started by this run ends with error
    statistics = collector.get_stats(case_context.evidence_id, name)
    if statistics is not None:
        assert statistics.status != "running"
        if statistics is not earlier_statistics:
            assert statistics.status == "error"


# --------------------------------------------------------------------------
# The run of the issue: Chromium Cookies
# --------------------------------------------------------------------------

COOKIES = "Users/A/AppData/Local/Google/Chrome/User Data/Default/Network/Cookies"
COOKIES_REASON = f"File list discovery for cookie databases failed (KeyError): {MISSING_KEY!r}"


@pytest.fixture
def case_statistics(case_context):
    """The statistics collector of the application, on the case's database."""
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=case_context.manager)
    yield collector
    StatisticsCollector.reset()


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


def test_chromium_cookies_with_a_discovery_that_raises(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch, case_statistics,
    evidence_logger, caplog,
):
    from extractors.browser.chromium.cookies.extractor import ChromiumCookiesExtractor
    from extractors.workers import WorkerCallbacks

    root = tmp_path / "partition1"
    write_file(root, COOKIES, b"SQLite format 3\x00cookies")
    add_to_file_list(evidence_db, case_context.evidence_id, f"/{COOKIES}", 1, import_source="fls")
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "chromium_cookies"
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }
    extractor = extractor_registry.get("chromium_cookies")

    def statistics_status():
        return get_extractor_statistics_by_name(
            case_context.manager, case_context.evidence_id, case_context.evidence_label,
            "chromium_cookies",
        )["status"]

    # The earlier good run: one cookie database, reused by a new run
    assert extractor.run_extraction(fs, output_dir, config, mock_callbacks()) is True
    earlier = json.loads((output_dir / "manifest.json").read_text())
    assert earlier["status"] == "ok" and len(earlier["files"]) == 1
    assert has_reusable_output(extractor, output_dir) is True
    assert statistics_status() == "success"

    def discovery(*args, **kwargs):  # noqa: ARG001
        raise KeyError(MISSING_KEY)

    monkeypatch.setattr(ChromiumCookiesExtractor, "_discover_files_multi_partition", discovery)
    callbacks = WorkerCallbacks(evidence_logger=evidence_logger, extractor_name="chromium_cookies")
    errors = []
    callbacks.error.connect(lambda error, details: errors.append((error, details)))

    with caplog.at_level(logging.ERROR):
        ok = extractor.run_extraction(fs, output_dir, config, callbacks)

    assert ok is False

    # The manifest is this run's: status error and the reason
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["run_id"] != earlier["run_id"]
    assert manifest["status"] == "error"
    assert manifest["notes"] == [COOKIES_REASON]
    assert has_reusable_output(extractor, output_dir) is False
    assert unusable_run_status(output_dir) == "error"

    # The statistics run ended with error
    assert statistics_status() == "error"

    # The reason, without a traceback, in the run log and in the evidence log
    assert errors == [("File list discovery failed", COOKIES_REASON)]
    evidence_logger._logger.logger.handlers[0].flush()
    log_lines = evidence_logger.log_path.read_text(encoding="utf-8").splitlines()
    assert [line for line in log_lines if line.endswith(f"File list discovery failed: {COOKIES_REASON}")]
    assert not [line for line in log_lines if "Traceback" in line]

    # The traceback is in the application log, in the record of the reason
    records = [record for record in caplog.records if COOKIES_REASON in record.getMessage()]
    assert len(records) == 1
    assert isinstance(records[0].exc_info[1], KeyError)
    assert "Traceback" not in records[0].getMessage()
