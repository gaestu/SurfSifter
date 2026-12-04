"""Minimal extraction runs of every registered extractor, for the
re-ingestion test (``tests/extractors/test_reingest_all_extractors.py``, #132).

``FIXTURES`` maps the registered extractor name to a ``ReingestFixture``. A
new extractor needs an entry here, or the test fails.
"""
from ._base import RUN_ID, ReingestFixture
from . import chromium, firefox, ie_legacy, other, safari

FIXTURES = {
    **chromium.FIXTURES,
    **firefox.FIXTURES,
    **ie_legacy.FIXTURES,
    **safari.FIXTURES,
    **other.FIXTURES,
}

__all__ = ["FIXTURES", "RUN_ID", "ReingestFixture"]
