"""Shared parts of the re-ingestion fixtures (#132)."""
from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

import pytest

# The run id of most fixture manifests
RUN_ID = "20260101T000000_run00132"
TIMESTAMP = "2026-01-01T00:00:00+00:00"

# build(output_dir, monkeypatch) writes a valid extraction output into
# output_dir. It may return a dict with
#   "config":  config keys for run_ingestion beyond evidence id and label
#   "prepare": callable(evidence_conn), run once before the first ingestion
Builder = Callable[[Path, pytest.MonkeyPatch], Optional[Dict[str, Any]]]


@dataclass(frozen=True)
class ReingestFixture:
    """A minimal extraction run of one registered extractor.

    Attributes:
        build: Writes the run (see ``Builder``).
        main_tables: Tables the first ingestion must write a row into, so the
            fixture cannot go stale without the test noticing.
        writes_nothing: Why the ingestion writes no row at all (then
            ``main_tables`` is empty).
        run_id_changes_in: Modes of the test in which the ingestion takes a
            new run id every time, so ``run_id`` (and ``discovered_by``,
            which can hold it) differs between the two ingestions and is
            left out of the comparison.
        evidence_wide_tables: Tables the extractor clears for the whole
            evidence before it ingests, by design (rows of another run of
            the evidence are deleted there; rows of another evidence are not).
        ingestion_time_columns: Columns, by table, that this extractor fills
            with the time of the ingestion; left out of the comparison.
    """

    build: Builder
    main_tables: Tuple[str, ...] = ()
    writes_nothing: str = ""
    run_id_changes_in: Tuple[str, ...] = ()
    evidence_wide_tables: Tuple[str, ...] = ()
    ingestion_time_columns: Mapping[str, Tuple[str, ...]] = field(default_factory=dict)


# Both modes of the test: Ingest Results twice, and a Run All that reuses the output
ALL_MODES = ("ingest_results", "run_all_reuse")


def write_manifest(directory: Path, files, *, run_id: Optional[str] = RUN_ID, **extra) -> None:
    """Write ``manifest.json``; ``run_id=None`` leaves the run id out."""
    manifest: Dict[str, Any] = {"status": "ok", "extraction_timestamp_utc": TIMESTAMP, "files": files}
    if run_id is not None:
        manifest["run_id"] = run_id
    manifest.update(extra)
    (directory / "manifest.json").write_text(json.dumps(manifest))


@lru_cache(maxsize=1)
def registry():
    from extractors.extractor_registry import ExtractorRegistry

    return ExtractorRegistry()


def extractor_module(name: str):
    """The module that defines the class of the registered extractor ``name``."""
    return sys.modules[type(registry().get(name)).__module__]
