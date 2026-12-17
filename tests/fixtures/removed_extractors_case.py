"""A case made by a version that still had Foremost Carver, Scalpel and Browser Carver (#242).

The three extractors were removed; a case keeps what they wrote. ``build``
makes a case folder with one evidence whose database holds such rows:

- pictures found by ``foremost_carver`` and ``scalpel`` (and one by
  ``swiftbeaver``), with their carved files in the output folders;
- rows of ``browser_carver`` in ``browser_cache_inventory``, ``urls``,
  ``browser_history`` and ``cookies``;
- the ``process_log`` rows of the runs and of their tool calls, the
  statistics rows and ``extracted_files`` rows.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict

from core.database import DatabaseManager, init_db
from core.database.helpers import (
    insert_browser_history_rows,
    insert_browser_inventory,
    insert_cookies,
    insert_image_with_discovery,
    insert_process_log,
    insert_urls,
    upsert_extractor_statistics,
)
from core.statistics_collector import ExtractorRunStats

EV = 1
LABEL = "EV-242"
REMOVED = ("foremost_carver", "scalpel", "browser_carver")
RUN = "20260301T100000_abcd1234"
BROWSER_CARVER_ROWS = f"browser_carver:1.2.0:{RUN}"
BROWSER_CARVER_RAW = f"browser_carver:raw_scan:{RUN}"
STARTED = "2026-03-01T10:00:00+00:00"
FINISHED = "2026-03-01T10:05:00+00:00"

# picture key -> (extractor, path below the output folder of the extractor, offset in the image)
PICTURES = {
    "foremost": ("foremost_carver", "carved/jpg/00123456.jpg", 123456 * 512),
    "scalpel": ("scalpel", "carved/jpg-1-0/00000007.jpg", 7 * 4096),
    "swiftbeaver": ("swiftbeaver", "20260301_100000/carved/jpeg/img1.jpg", 4096),
}


@dataclass
class OldCase:
    case_dir: Path
    case_db_path: Path
    evidence_db_path: Path
    image_ids: Dict[str, int]

    @property
    def evidence_dir(self) -> Path:
        return self.evidence_db_path.parent


def _jpeg(seed: int) -> bytes:
    import io
    import random

    from PIL import Image

    rnd = random.Random(seed)
    image = Image.frombytes("RGB", (8, 8), bytes(rnd.randrange(256) for _ in range(8 * 8 * 3))).resize((64, 48))
    buffer = io.BytesIO()
    image.save(buffer, "JPEG", quality=90)
    return buffer.getvalue()


def build(tmp_path: Path) -> OldCase:
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "OLD242_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_242", "Case of an earlier version", "2026-03-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, LABEL, "/evidence/disk.E01", "2026-03-01T00:00:00Z"),
        )
    case_conn.close()

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label=LABEL)
    evidence_db_path = manager.evidence_db_path(EV, LABEL)
    evidence_dir = evidence_db_path.parent

    import hashlib

    image_ids: Dict[str, int] = {}
    for seed, (key, (extractor, rel_path, offset)) in enumerate(PICTURES.items(), start=1):
        data = _jpeg(seed)
        carved = evidence_dir / extractor / rel_path
        carved.parent.mkdir(parents=True, exist_ok=True)
        carved.write_bytes(data)
        image_id, _new = insert_image_with_discovery(
            conn, EV,
            {"rel_path": rel_path, "filename": Path(rel_path).name, "md5": hashlib.md5(data).hexdigest(),
             "sha256": hashlib.sha256(data).hexdigest(), "size_bytes": len(data)},
            {"discovered_by": extractor, "run_id": RUN, "carved_offset_bytes": offset,
             "carved_tool_output": rel_path},
        )
        image_ids[key] = image_id

    inventory_id = insert_browser_inventory(
        conn, evidence_id=EV, browser="chrome", artifact_type="history", run_id=RUN,
        extracted_path="carved/sqlite/00000001.sqlite", extraction_status="ok",
        extraction_timestamp_utc=FINISHED, logical_path="carved/sqlite/00000001.sqlite",
        extraction_tool="foremost",
    )
    conn.execute(
        "UPDATE browser_cache_inventory SET discovered_by = ?, ingestion_status = 'ok' WHERE id = ?",
        (BROWSER_CARVER_ROWS, inventory_id),
    )
    insert_browser_history_rows(conn, EV, [{
        "url": "https://carved.example/history", "title": "Carved", "browser": "chrome", "profile": "carved",
        "source_path": "carved/sqlite/00000001.sqlite", "discovered_by": BROWSER_CARVER_ROWS, "run_id": RUN,
    }])
    insert_cookies(conn, EV, [{
        "browser": "chrome", "name": "sid", "domain": "carved.example", "value": "v1", "path": "/",
        "source_path": "carved/sqlite/00000002.sqlite", "discovered_by": BROWSER_CARVER_ROWS, "run_id": RUN,
    }])
    insert_urls(conn, EV, [{
        "url": "https://raw.example/found", "domain": "raw.example", "discovered_by": BROWSER_CARVER_RAW,
        "source_path": "raw_urls.txt", "run_id": RUN,
    }])

    # The runs, and the programs Foremost Carver started (rows as #126 wrote them)
    for extractor in REMOVED:
        for phase, count in (("extract", 2), ("ingest", 2)):
            insert_process_log(
                conn, EV, f"{extractor}:{phase}", f"{extractor} {phase}", started_at=STARTED,
                finished_at=FINISHED, exit_code=0, run_id=RUN, extractor_name=extractor,
                extractor_version="1.2.0", record_count=count,
                records_ingested=count if phase == "ingest" else None,
            )
    for tool in ("ewfmount", "foremost", "fusermount"):
        insert_process_log(
            conn, EV, tool, f"/usr/bin/{tool} image.E01", started_at=STARTED, finished_at=FINISHED,
            exit_code=0, run_id=RUN, extractor_name=f"foremost_carver:{tool}",
        )
    for extractor, rel_path in (("foremost_carver", "carved/jpg/00123456.jpg"),
                                ("scalpel", "carved/jpg-1-0/00000007.jpg")):
        conn.execute(
            "INSERT INTO extracted_files (evidence_id, extractor_name, run_id, extracted_at_utc, dest_rel_path, "
            "dest_filename, status) VALUES (?, ?, ?, ?, ?, ?, 'ok')",
            (EV, extractor, RUN, FINISHED, rel_path, Path(rel_path).name),
        )
    conn.commit()

    started = datetime(2026, 3, 1, 10, 0, tzinfo=timezone.utc)
    finished = datetime(2026, 3, 1, 10, 5, tzinfo=timezone.utc)
    for extractor, kind in (("foremost_carver", "images"), ("scalpel", "images"), ("browser_carver", "records")):
        upsert_extractor_statistics(manager, ExtractorRunStats(
            evidence_id=EV, evidence_label=LABEL, extractor_name=extractor, run_id=RUN, started_at=started,
            finished_at=finished, duration_seconds=300.0, status="success", discovered={kind: 2},
            ingested={kind: 2}, extraction_status="success", ingestion_status="success",
        ))
    manager.close_all()
    return OldCase(case_dir, case_db_path, evidence_db_path, image_ids)
