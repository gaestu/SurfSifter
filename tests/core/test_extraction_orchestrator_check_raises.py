"""The extraction orchestrator answers a check that raises as "cannot run" (issue #220).

``run_extraction_pipeline`` called ``can_run_extraction`` and
``can_run_ingestion`` outside a ``try``, so a check that raised ended the
whole pipeline. Now such an extractor is skipped with the error as the
reason, and the next extractor runs.
"""
from __future__ import annotations

from typing import List
from unittest.mock import MagicMock, patch

import pytest

from core.extraction_orchestrator import run_extraction_pipeline
from extractors.base import BaseExtractor, ExtractorMetadata

CHECK_FAILED = "The check whether it can run failed: ValueError: no <b>manifest</b>"


class _Extractor(BaseExtractor):
    def __init__(
        self, name: str, *, raise_in: str | None = None, can_ingest: bool = True,
        downstream: List[str] = (),
    ) -> None:
        self._name = name
        self._raise_in = raise_in
        self._can_ingest = can_ingest
        self._downstream = list(downstream)
        self.extracted = 0
        self.ingested = 0

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=self._name, display_name=self._name, description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=self._can_ingest,
        )

    @property
    def downstream_extractors(self) -> List[str]:
        return self._downstream

    def can_run_extraction(self, evidence_fs):
        if self._raise_in == "extraction":
            raise ValueError("no <b>manifest</b>")
        return True, ""

    def can_run_ingestion(self, output_dir):
        if self._raise_in == "ingestion":
            raise ValueError("no <b>manifest</b>")
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return case_root / "evidences" / evidence_label / self._name

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        self.extracted += 1
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        self.ingested += 1
        return {}


def run_pipeline(tmp_path, extractors, downstream=None, fs=None):
    registry = MagicMock()
    registry.get_all.return_value = extractors
    registry.get.side_effect = lambda name: (downstream or {}).get(name)
    case_conn = MagicMock()
    case_conn.execute.return_value.fetchone.return_value = {"label": "ev"}
    case_conn.row_factory = None
    case_root = tmp_path / "case"
    case_root.mkdir()
    with patch("core.extraction_orchestrator.ExtractorRegistry", return_value=registry):
        with patch("core.extraction_orchestrator.slugify_label", return_value="ev"):
            return run_extraction_pipeline(
                fs=fs if fs is not None else MagicMock(),
                case_conn=case_conn,
                evidence_conn=MagicMock(),
                evidence_id=1,
                case_root=case_root,
                selected_extractors=[ext.metadata.name for ext in extractors],
            )


@pytest.mark.parametrize("phase", ["extraction", "ingestion"])
def test_a_check_that_raises_skips_the_extractor_with_the_error(tmp_path, phase):
    bad = _Extractor("bad", raise_in=phase)
    good = _Extractor("good")

    summary = run_pipeline(tmp_path, [bad, good])

    assert summary.failed_extractors == []
    assert summary.skipped_extractors == [f"bad {phase}: {CHECK_FAILED}"]
    assert good.extracted == 1 and good.ingested == 1
    if phase == "extraction":
        assert bad.extracted == 0
    else:
        assert bad.extracted == 1 and bad.ingested == 0


def test_a_check_of_a_path_based_extractor_that_raises_skips_it(tmp_path):
    bad = _Extractor("bulk_extractor", raise_in="extraction", can_ingest=False)
    good = _Extractor("good")
    fs = MagicMock()
    fs.source_path = tmp_path / "image.E01"

    summary = run_pipeline(tmp_path, [bad, good], fs=fs)

    assert summary.skipped_extractors == [f"bulk_extractor extraction: {CHECK_FAILED}"]
    assert bad.extracted == 0
    assert good.extracted == 1


def test_a_check_of_a_downstream_ingestion_that_raises_is_passed_over(tmp_path):
    parent = _Extractor("parent", can_ingest=False, downstream=["child", "other"])
    child = _Extractor("child", raise_in="ingestion")
    other = _Extractor("other")

    summary = run_pipeline(tmp_path, [parent], downstream={"child": child, "other": other})

    assert summary.failed_extractors == []
    assert child.ingested == 0
    assert other.ingested == 1
