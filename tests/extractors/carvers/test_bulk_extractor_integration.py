"""What bulk_extractor wrote is in the evidence database after its ingestion.

The extractor runs as the application runs it: the extraction with its output
folder and settings, then the ingestion with the evidence connection. The tool
itself is not started: the output folder holds the files of an earlier run and
the extraction reuses them.
"""
from __future__ import annotations

from pathlib import Path
from typing import Dict
from unittest.mock import MagicMock, patch

import pytest

from extractors.carvers.bulk_extractor import BulkExtractorExtractor
from extractors.extractor_registry import ExtractorRegistry

pytestmark = pytest.mark.integration

ALL_TYPES = ["url", "email", "domain", "ip", "telephone", "ccn", "bitcoin", "ether"]
BITCOIN = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
ETHER = "0x742d35Cc6634C0532925a3b844Bc9e7595f0bEb"


def _callbacks() -> MagicMock:
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    return callbacks


@pytest.fixture
def output_dir(tmp_path) -> Path:
    folder = tmp_path / "bulk_extractor"
    folder.mkdir()
    return folder


def _run(output_dir: Path, conn, case_context, files: Dict[str, str], artifact_types=ALL_TYPES):
    for name, content in files.items():
        (output_dir / name).write_text(content)
    config = {
        "evidence_id": case_context.evidence_id, "evidence_label": case_context.evidence_label,
        "output_reuse_policy": "reuse", "artifact_types": artifact_types,
    }
    extractor = BulkExtractorExtractor()
    with patch("extractors.carvers.bulk_extractor.extractor.run_streamed") as tool:
        assert extractor.run_extraction(Path("/evidence/image.E01"), output_dir, config, _callbacks()) is True
    assert not tool.called, "the output that is there is reused"
    callbacks = _callbacks()
    result = extractor.run_ingestion(output_dir, conn, case_context.evidence_id, config, callbacks)
    assert result.status == "success", callbacks.on_error.call_args_list
    return result


def _rows(conn, table: str) -> list:
    return conn.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()


def test_each_file_of_the_output_is_stored_in_its_table(output_dir, evidence_db, case_context):
    result = _run(output_dir, evidence_db, case_context, {
        "url.txt": "# Bulk Extractor output\n100\thttps://example.com/a\n200\thttps://example.com/b\n",
        "email.txt": "# Email addresses\n150\tuser@example.com\n",
        "domain.txt": "300\texample.com\n",
        "ip.txt": "400\t192.168.1.1\n",
        "telephone.txt": "500\t+1-555-1234\n",
        "ccn.txt": "600\t4111111111111111\n",
        "bitcoin.txt": f"700\t{BITCOIN}\n",
        "ether.txt": f"800\t{ETHER}\n",
    })

    urls = _rows(evidence_db, "urls")
    assert [row["url"] for row in urls] == ["https://example.com/a", "https://example.com/b"]
    assert len({row["run_id"] for row in urls}) == 1 and urls[0]["run_id"]
    assert [row["email"] for row in _rows(evidence_db, "emails")] == ["user@example.com"]
    assert [row["domain"] for row in _rows(evidence_db, "domains")] == ["example.com"]
    assert [row["ip_address"] for row in _rows(evidence_db, "ip_addresses")] == ["192.168.1.1"]
    assert len(_rows(evidence_db, "telephone_numbers")) == 1
    assert [row["address"] for row in _rows(evidence_db, "bitcoin_addresses")] == [BITCOIN]
    assert len(_rows(evidence_db, "ethereum_addresses")) == 1
    # Card numbers are counted in the log and not stored: no table has them
    assert "ccn" not in result.written and "credit_cards" not in result.written


def test_a_stored_row_names_its_source_and_offset(output_dir, evidence_db, case_context):
    _run(output_dir, evidence_db, case_context, {"url.txt": "12345\thttps://example.com/path\n"})

    (url,) = _rows(evidence_db, "urls")
    assert url["discovered_by"] == "bulk_extractor:url"
    assert "url.txt" in url["source_path"] and "12345" in url["source_path"]


def test_only_the_chosen_types_are_stored(output_dir, evidence_db, case_context):
    _run(output_dir, evidence_db, case_context, {
        "url.txt": "100\thttps://example.com/\n", "email.txt": "200\tuser@example.com\n",
    }, artifact_types=["url"])

    assert len(_rows(evidence_db, "urls")) == 1
    assert _rows(evidence_db, "emails") == []


def test_a_missing_tool_ends_the_extraction_with_an_error(output_dir):
    tool = MagicMock(available=False, version=None)
    callbacks = _callbacks()
    with patch("extractors.carvers.bulk_extractor.extractor.discover_tools", return_value={"bulk_extractor": tool}):
        assert BulkExtractorExtractor().run_extraction(
            Path("/evidence/image.E01"), output_dir, {"evidence_id": 1}, callbacks
        ) is False

    assert "not available" in callbacks.on_error.call_args.args[0]


@pytest.mark.parametrize("name", ["bulk_extractor", "swiftbeaver"])
def test_a_carver_names_the_tool_it_needs(name):
    assert ExtractorRegistry().get(name).metadata.requires_tools == [name]
