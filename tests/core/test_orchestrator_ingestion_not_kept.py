"""The extraction pipeline reads how an ingestion ended (issue #155).

``run_ingestion`` does not raise for a failed or cancelled ingestion; it
returns a result. The pipeline counted every ingestion that did not raise
as done.
"""
from __future__ import annotations

import pytest

from core.extraction_orchestrator import _raise_if_not_kept
from extractors._shared.ingestion_frame import IngestionResult


def _result(status: str, **attributes) -> IngestionResult:
    result = IngestionResult({"urls": 3}, status=status)
    for name, value in attributes.items():
        setattr(result, name, value)
    return result


@pytest.mark.parametrize("result", [
    _result("success"),
    _result("partial", missing=["History of profile 2 could not be read"]),
    {"urls": 3},
    {},
    True,
])
def test_a_kept_ingestion_does_not_raise(result):
    _raise_if_not_kept(result)


def test_a_failed_ingestion_raises_with_its_reason():
    with pytest.raises(RuntimeError, match="ingestion ended error: the manifest is missing"):
        _raise_if_not_kept(_result("error", error="the manifest is missing"))


def test_a_cancelled_ingestion_raises():
    with pytest.raises(RuntimeError, match="ingestion ended cancelled"):
        _raise_if_not_kept(_result("cancelled"))


def test_false_raises():
    with pytest.raises(RuntimeError, match="ingestion ended error"):
        _raise_if_not_kept(False)
