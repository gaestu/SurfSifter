"""One run id per extractor run, over all extractors (issue #168).

The worker that starts an extraction makes its run id and passes it in
``config["run_id"]``; every extractor takes it and makes none of its own:

* no module under ``src/extractors`` makes a run id but
  ``extractors/_shared/run_id.py``;
* every registered extractor that extracts, run on an empty evidence with a
  run id in its config, writes that id into its manifest and its statistics.

The ingestion side is in ``test_process_log_run_id_all_extractors.py``.
"""
from __future__ import annotations

import inspect
import json
import re
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from core.evidence_fs import MountedFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import last_run_manifest
from extractors._shared.run_id import is_run_id, new_run_id, run_id_for
from extractors.extractor_registry import ExtractorRegistry

SRC = Path(__file__).resolve().parents[2] / "src" / "extractors"
RUN_ID = "20270303T030303_feedc0de"


def _extracting():
    return sorted(
        name for name in ExtractorRegistry().list_names()
        if ExtractorRegistry().get(name).metadata.can_extract
    )


# --------------------------------------------------------------- the source
def test_no_extractor_makes_a_run_id_of_its_own():
    allowed = {SRC / "_shared" / "run_id.py"}
    makers = re.compile(r"uuid4|def _?generate_run_id\b|run_id\s*=.*strftime")
    found = [
        f"{path.relative_to(SRC)}:{number}: {line.strip()}"
        for path in sorted(SRC.rglob("*.py")) if path not in allowed
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if makers.search(line)
    ]
    assert found == []


@pytest.mark.parametrize("name", _extracting())
def test_every_extraction_takes_the_run_id_of_its_config(name):
    source = inspect.getsource(type(ExtractorRegistry().get(name)).run_extraction)
    assert "run_id_for(" in source


# --------------------------------------------------------------- the run id
def test_a_new_run_id_starts_with_the_time_and_is_unique():
    ids = {new_run_id() for _ in range(20)}
    assert len(ids) == 20
    for run_id in ids:
        assert re.fullmatch(r"\d{8}T\d{6}_[0-9a-f]{8}", run_id)
        assert is_run_id(run_id)


def test_run_id_for_takes_the_config_and_makes_one_only_without():
    assert run_id_for({"run_id": RUN_ID}) == RUN_ID
    assert is_run_id(run_id_for({}))
    assert is_run_id(run_id_for(None))
    assert is_run_id(run_id_for({"run_id": ""}))


@pytest.mark.parametrize("value", ["../x", "a/b", "a\\b", ".hidden", "x" * 200, "a b", 5])
def test_run_id_for_refuses_a_run_id_that_cannot_name_a_folder(value):
    with pytest.raises(ValueError):
        run_id_for({"run_id": value})


@pytest.mark.parametrize(
    "value", ["20261201_090000", "20261201_0900_ab12cd34", "fs_20261201_090000_ab12cd34", RUN_ID]
)
def test_the_run_ids_of_earlier_versions_are_run_ids(value):
    """So that the manifest of an earlier run is ingested under its id."""
    assert is_run_id(value)


# --------------------------------------------------------------- a run
@pytest.fixture
def statistics(case_context):
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(case_context.manager)
    yield collector
    StatisticsCollector.reset()


@pytest.mark.parametrize("name", _extracting())
def test_an_extraction_writes_the_run_id_of_its_config(name, case_context, statistics, tmp_path, qtbot):  # noqa: ARG001
    """On an empty evidence, every extractor ends early (no file list, no
    tool, nothing found) and still records its run under the given id."""
    extractor = type(ExtractorRegistry().get(name))()
    root = tmp_path / "evidence"
    root.mkdir()
    output_dir = tmp_path / "output"
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    config = {
        "run_id": RUN_ID,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
        "db_manager": case_context.manager,
    }
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    try:
        if "evidence_source_path" in inspect.signature(extractor.run_extraction).parameters:
            extractor.run_extraction(tmp_path / "missing.E01", output_dir, config, callbacks)
        else:
            extractor.run_extraction(MountedFS(root), output_dir, config, callbacks)
    except Exception:
        # Not what this test is about: an extractor that fails on an empty
        # evidence has still taken the run id before
        pass
    finally:
        conn.close()

    manifest_path = last_run_manifest(output_dir) if output_dir.exists() else None
    manifest_run_id = json.loads(manifest_path.read_text())["run_id"] if manifest_path else None
    stats = statistics.get_stats(case_context.evidence_id, name)
    assert manifest_path is not None or stats is not None, "the run recorded no run id"
    if manifest_path is not None:
        assert manifest_run_id == RUN_ID
    if stats is not None:
        assert stats.run_id == RUN_ID


# --------------------------------------------------------------- output without a manifest
@pytest.mark.parametrize("name", ["bulk_extractor", "swiftbeaver"])
def test_the_run_id_of_an_output_kept_in_extraction_info(name, tmp_path):
    extractor = type(ExtractorRegistry().get(name))()
    assert extractor.output_run_id(tmp_path) is None
    if name == "swiftbeaver":
        # The run id belongs to the run folder of the output (#126)
        (tmp_path / "20261211_120000" / "metadata").mkdir(parents=True)
    (tmp_path / "extraction_info.json").write_text(json.dumps({"run_id": RUN_ID}))
    assert extractor.output_run_id(tmp_path) == RUN_ID
    (tmp_path / "extraction_info.json").write_text(json.dumps({"run_id": "../x"}))
    assert extractor.output_run_id(tmp_path) is None
    (tmp_path / "extraction_info.json").write_text("[1]")
    assert extractor.output_run_id(tmp_path) is None


# --------------------------------------------------------------- run folders of two versions
def test_run_folders_of_older_and_newer_run_ids_sort_by_their_time(tmp_path):
    """``20261211_090000`` (older id) is before ``20261211T080000_…`` by name, after it by time."""
    from extractors._shared.output_reuse import manifest_run_id, run_folder_sort_key

    older_format_later = "20261211_090000"
    newer_format_earlier = "20261211T080000_aaaaaaaa"
    for name in (older_format_later, newer_format_earlier):
        (tmp_path / name).mkdir()
        (tmp_path / name / "manifest.json").write_text(json.dumps({"run_id": name, "status": "ok"}))

    assert sorted([newer_format_earlier, older_format_later], key=run_folder_sort_key)[-1] == older_format_later
    assert last_run_manifest(tmp_path).parent.name == older_format_later
    assert manifest_run_id(tmp_path) == older_format_later
