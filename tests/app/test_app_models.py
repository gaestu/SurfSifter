import sqlite3
from pathlib import Path

from app.data.case_data import CaseDataAccess
from core.database import insert_os_indicators
from tests.fixtures.helpers import prepare_case_with_data


def test_case_data_access_counts(tmp_path: Path) -> None:
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    counts = case_data.get_evidence_counts(evidence_id)
    assert counts.urls == 1
    assert counts.images == 1
    assert counts.indicators == 1
    assert counts.last_run_utc is None

    urls = case_data.iter_urls(evidence_id, limit=10)
    assert urls and urls[0]["url"] == "https://example.com"

    images = case_data.iter_images(evidence_id, limit=10)
    assert images and images[0]["filename"] == "file.jpg"

    indicators = case_data.iter_indicators(evidence_id)
    assert indicators and indicators[0]["name"] == "ComputerName"


def test_iter_indicators_returns_partition_index(tmp_path: Path) -> None:
    """Rows say which partition their hive or plist was read from (issue #93)."""
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    try:
        # The fixture row was written without a partition, like before #93
        old = case_data.iter_indicators(evidence_id)
        assert [row["partition_index"] for row in old] == [None]

        conn = sqlite3.connect(case_data._db_manager.evidence_db_path(evidence_id, label="EVID"))
        with conn:
            insert_os_indicators(conn, evidence_id, [
                {
                    "type": "system:computer_name",
                    "name": "ComputerName",
                    "value": f"PC-{partition}",
                    "hive": "Windows/System32/config/SYSTEM",
                    "provenance": "registry",
                    "partition_index": partition,
                }
                for partition in (2, 10)
            ])
        conn.close()

        rows = case_data.iter_indicators(evidence_id)
        assert {row["value"]: row["partition_index"] for row in rows} == {
            "TEST-PC": None, "PC-2": 2, "PC-10": 10,
        }
        # The type filter keeps the column
        filtered = case_data.iter_indicators(evidence_id, indicator_type="system:computer_name")
        assert sorted(row["partition_index"] for row in filtered) == [2, 10]
        assert {row["type"] for row in filtered} == {"system:computer_name"}
    finally:
        case_data.close()
