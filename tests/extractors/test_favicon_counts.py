"""The favicon count of an ingestion equals the favicon rows written (issue #116).

A database can hold the same icon more than once (one bitmap for several icon
URLs). The icon is stored once per source database, so it must be counted
once, and the page mappings of every icon URL must point to that one row.
"""
from __future__ import annotations

import json
import sqlite3
from io import BytesIO
from pathlib import Path
from unittest.mock import MagicMock

from PIL import Image

from extractors.browser.chromium.favicons._parsers import parse_favicons_database
from extractors.browser.firefox.favicons import FirefoxFaviconsExtractor
from extractors.browser.safari.favicons.ingestion import FaviconsIngestionHandler


def _png_bytes(size=(16, 16)) -> bytes:
    buf = BytesIO()
    Image.new("RGB", size, color=(200, 30, 30)).save(buf, format="PNG")
    return buf.getvalue()


def _favicon_rows(conn, run_id):
    return [
        row[0] for row in conn.execute(
            "SELECT id FROM favicons WHERE run_id = ? ORDER BY id", (run_id,)
        )
    ]


def _mapping_targets(conn, run_id):
    return sorted(
        (row[0], row[1]) for row in conn.execute(
            "SELECT page_url, favicon_id FROM favicon_mappings WHERE run_id = ?", (run_id,)
        )
    )


# ---------------------------------------------------------------------------
# Chromium
# ---------------------------------------------------------------------------

def _chromium_db(path: Path) -> Path:
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE favicons (id INTEGER PRIMARY KEY, url TEXT NOT NULL, icon_type INTEGER DEFAULT 1)")
    conn.execute(
        "CREATE TABLE favicon_bitmaps (id INTEGER PRIMARY KEY, icon_id INTEGER NOT NULL,"
        " last_updated INTEGER DEFAULT 0, image_data BLOB, width INTEGER, height INTEGER)"
    )
    conn.execute("CREATE TABLE icon_mapping (id INTEGER PRIMARY KEY, page_url TEXT NOT NULL, icon_id INTEGER NOT NULL)")
    data = _png_bytes()
    for icon_id, url in ((1, "https://a.example/favicon.ico"), (2, "https://b.example/favicon.ico")):
        conn.execute("INSERT INTO favicons (id, url) VALUES (?, ?)", (icon_id, url))
        conn.execute(
            "INSERT INTO favicon_bitmaps (icon_id, last_updated, image_data, width, height) VALUES (?, 0, ?, 16, 16)",
            (icon_id, data),
        )
    conn.execute("INSERT INTO icon_mapping (page_url, icon_id) VALUES ('https://a.example/', 1)")
    conn.execute("INSERT INTO icon_mapping (page_url, icon_id) VALUES ('https://b.example/', 2)")
    conn.commit()
    conn.close()
    return path


def _parse_chromium(db_path, evidence_db, evidence_id, run_id, output_dir):
    return parse_favicons_database(
        db_path=db_path,
        evidence_conn=evidence_db,
        evidence_id=evidence_id,
        run_id=run_id,
        browser="chrome",
        profile="Default",
        file_info={
            "source_path": "/Users/A/AppData/Local/Google/Chrome/User Data/Default/Favicons",
            "partition_index": 2,
            "fs_type": "NTFS",
        },
        output_dir=output_dir,
        extractor_name="chromium_favicons",
        extractor_version="test",
        callbacks=MagicMock(),
    )


def test_chromium_same_icon_twice_counts_once(evidence_db, case_context, tmp_path) -> None:
    db_path = _chromium_db(tmp_path / "Favicons")
    output_dir = tmp_path / "out"
    output_dir.mkdir()

    favicon_count, mapping_count, _ = _parse_chromium(
        db_path, evidence_db, case_context.evidence_id, "run1", output_dir
    )
    evidence_db.commit()

    rows = _favicon_rows(evidence_db, "run1")
    assert favicon_count == 1 == len(rows)
    assert mapping_count == 2
    assert _mapping_targets(evidence_db, "run1") == [
        ("https://a.example/", rows[0]),
        ("https://b.example/", rows[0]),
    ]


def test_chromium_run_ingested_again_under_new_run_id_counts_its_own_rows(evidence_db, case_context, tmp_path) -> None:
    """Since migration 0013 (#131) every run has its own favicon rows."""
    db_path = _chromium_db(tmp_path / "Favicons")
    output_dir = tmp_path / "out"
    output_dir.mkdir()

    _parse_chromium(db_path, evidence_db, case_context.evidence_id, "run1", output_dir)
    favicon_count, mapping_count, _ = _parse_chromium(
        db_path, evidence_db, case_context.evidence_id, "run2", output_dir
    )
    evidence_db.commit()

    second_rows = _favicon_rows(evidence_db, "run2")
    assert favicon_count == 1 == len(second_rows)
    assert second_rows != _favicon_rows(evidence_db, "run1")
    # The pages of the new run point to the row of the new run
    assert mapping_count == 2
    assert {target for _, target in _mapping_targets(evidence_db, "run2")} == set(second_rows)


# ---------------------------------------------------------------------------
# Firefox
# ---------------------------------------------------------------------------

def _firefox_db(path: Path) -> Path:
    conn = sqlite3.connect(str(path))
    conn.execute(
        "CREATE TABLE moz_icons (id INTEGER PRIMARY KEY, icon_url TEXT, fixed_icon_url_hash INTEGER,"
        " width INTEGER DEFAULT 16, root INTEGER DEFAULT 0, expire_ms INTEGER DEFAULT 0, data BLOB)"
    )
    conn.execute("CREATE TABLE moz_pages_w_icons (id INTEGER PRIMARY KEY, page_url TEXT NOT NULL)")
    conn.execute("CREATE TABLE moz_icons_to_pages (page_id INTEGER NOT NULL, icon_id INTEGER NOT NULL)")
    data = _png_bytes()
    conn.execute("INSERT INTO moz_icons (id, icon_url, width, data) VALUES (1, 'https://a.example/favicon.ico', 16, ?)", (data,))
    conn.execute("INSERT INTO moz_icons (id, icon_url, width, data) VALUES (2, 'https://b.example/favicon.ico', 16, ?)", (data,))
    conn.execute("INSERT INTO moz_pages_w_icons (id, page_url) VALUES (1, 'https://a.example/')")
    conn.execute("INSERT INTO moz_pages_w_icons (id, page_url) VALUES (2, 'https://b.example/')")
    conn.execute("INSERT INTO moz_icons_to_pages (page_id, icon_id) VALUES (1, 1)")
    conn.execute("INSERT INTO moz_icons_to_pages (page_id, icon_id) VALUES (2, 2)")
    conn.commit()
    conn.close()
    return path


def test_firefox_same_icon_twice_counts_once(evidence_db, case_context, tmp_path) -> None:
    db_path = _firefox_db(tmp_path / "favicons.sqlite")
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    file_info = {
        "source_path": "/Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/favicons.sqlite",
        "partition_index": 2,
        "fs_type": "NTFS",
    }

    favicon_count, mapping_count, _, _ = FirefoxFaviconsExtractor()._ingest_favicons(
        db_path, evidence_db, case_context.evidence_id, "run1",
        "firefox", "x.default", file_info, MagicMock(), output_dir,
    )
    evidence_db.commit()

    rows = _favicon_rows(evidence_db, "run1")
    assert favicon_count == 1 == len(rows)
    assert mapping_count == 2
    assert _mapping_targets(evidence_db, "run1") == [
        ("https://a.example/", rows[0]),
        ("https://b.example/", rows[0]),
    ]


# ---------------------------------------------------------------------------
# Safari
# ---------------------------------------------------------------------------

class _Callbacks:
    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, *args, **kwargs):
        pass

    def on_error(self, *args, **kwargs):
        pass

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False


SAFARI_DB_SOURCE = "Users/alice/Library/Safari/Favicon Cache/Favicons.db"


def _safari_run(output_dir: Path, run_id: str, png: bytes) -> None:
    """One Safari run: a database with two icons whose cache files are identical,
    and one touch icon cache file."""
    run_dir = output_dir / run_id
    (run_dir / "favicons" / "alice").mkdir(parents=True)
    (run_dir / "touch_icons" / "alice").mkdir(parents=True)

    db_path = run_dir / "favicons" / "alice" / "Favicons.db"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        "CREATE TABLE icon_info (uuid TEXT PRIMARY KEY, url TEXT, timestamp REAL,"
        " width INTEGER, height INTEGER, has_generated_representations INTEGER)"
    )
    conn.execute("CREATE TABLE page_url (uuid TEXT, url TEXT)")
    for uuid, host in (("uuid1", "a"), ("uuid2", "b")):
        conn.execute(
            "INSERT INTO icon_info VALUES (?, ?, 730000000.0, 16, 16, 1)",
            (uuid, f"https://{host}.example/favicon.ico"),
        )
        conn.execute("INSERT INTO page_url VALUES (?, ?)", (uuid, f"https://{host}.example/"))
    conn.commit()
    conn.close()

    files = [{
        "artifact_type": "favicons_db",
        "local_path": str(db_path),
        "source_path": SAFARI_DB_SOURCE,
        "profile": "alice",
        "user": "alice",
    }]
    for uuid in ("uuid1", "uuid2"):
        cache_file = run_dir / "favicons" / "alice" / uuid
        cache_file.write_bytes(png)
        files.append({
            "artifact_type": "favicon_cache_file",
            "local_path": str(cache_file),
            "source_path": f"Users/alice/Library/Safari/Favicon Cache/{uuid}",
            "profile": "alice",
            "user": "alice",
        })
    touch_file = run_dir / "touch_icons" / "alice" / "touch_1"
    touch_file.write_bytes(_png_bytes((32, 32)))
    files.append({
        "artifact_type": "touch_icon_file",
        "local_path": str(touch_file),
        "source_path": "Users/alice/Library/Safari/Touch Icons Cache/touch_1",
        "profile": "alice",
        "user": "alice",
    })

    (run_dir / "manifest.json").write_text(json.dumps({
        "run_id": run_id,
        "status": "ok",
        "extraction_timestamp_utc": "2026-01-01T00:00:00+00:00",
        "files": files,
    }))


def test_safari_same_icon_twice_counts_once(evidence_db, case_context, tmp_path) -> None:
    output_dir = tmp_path / "safari_favicons"
    _safari_run(output_dir, "20260101T000000_run1", _png_bytes())

    stats = FaviconsIngestionHandler("safari_favicons", "test").run(
        output_dir, evidence_db, case_context.evidence_id, {}, _Callbacks()
    )

    rows = _favicon_rows(evidence_db, "20260101T000000_run1")
    # One row for the two identical database icons, one for the touch icon
    assert stats["favicons_inserted"] == 2 == len(rows)
    db_row = evidence_db.execute(
        "SELECT id FROM favicons WHERE source_path = ?", (SAFARI_DB_SOURCE,)
    ).fetchone()[0]
    assert _mapping_targets(evidence_db, "20260101T000000_run1") == [
        ("https://a.example/", db_row),
        ("https://b.example/", db_row),
    ]


def test_safari_run_ingested_again_under_new_run_id_counts_its_own_rows(evidence_db, case_context, tmp_path) -> None:
    """Since migration 0013 (#131) every run has its own favicon rows."""
    output_dir = tmp_path / "safari_favicons"
    png = _png_bytes()
    _safari_run(output_dir, "20260101T000000_run1", png)
    handler = FaviconsIngestionHandler("safari_favicons", "test")
    first = handler.run(output_dir, evidence_db, case_context.evidence_id, {}, _Callbacks())

    # A later run of the same files; the rows of the first run are still there
    _safari_run(output_dir, "20260102T000000_run2", png)
    second = handler.run(output_dir, evidence_db, case_context.evidence_id, {}, _Callbacks())

    assert first["favicons_inserted"] == 2
    assert second["favicons_inserted"] == 2 == len(_favicon_rows(evidence_db, "20260102T000000_run2"))
