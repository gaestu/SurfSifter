"""Tests for the pHash prefix (``images.phash_prefix``).

The prefix (first 16 bits of the hash as an integer) is still computed and
written on every insert. Find Similar no longer reads it (#137): it compares
every hash; see tests/app/test_find_similar_images.py.
"""

import importlib.util
import sqlite3
import sys
from pathlib import Path
from typing import List

import pytest
from PIL import Image

from core import phash as phash_module
from core.phash import compute_phash_prefix
from core.database import migrate, insert_images
from core.database import EVIDENCE_MIGRATIONS_DIR


def create_test_db(tmp_path: Path) -> sqlite3.Connection:
    """Create test database with schema."""
    db_path = tmp_path / "evidence.sqlite"
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    return conn


class TestPhashPrefix:
    """Test phash prefix computation."""

    def test_import_does_not_reset_pillow_pixel_limit(self, monkeypatch):
        """
        Imports a second copy of the module under a name of its own. A reload
        would replace its classes for the whole test process: a PhashResult
        imported before is then not equal to a new one.
        """
        sentinel_limit = 123_456_789
        monkeypatch.setattr(Image, "MAX_IMAGE_PIXELS", sentinel_limit)
        spec = importlib.util.spec_from_file_location("core.phash_second_copy", phash_module.__file__)
        second_copy = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, spec.name, second_copy)
        result_class = phash_module.PhashResult

        spec.loader.exec_module(second_copy)

        assert Image.MAX_IMAGE_PIXELS == sentinel_limit
        assert second_copy.PhashResult is not result_class
        assert phash_module.PhashResult is result_class

    def test_compute_prefix_valid(self):
        """Valid 16-char hex phash returns integer prefix."""
        phash = "a1b2c3d4e5f60718"  # 16-char hex
        prefix = compute_phash_prefix(phash)

        # First 4 chars "a1b2" = 0xa1b2 = 41394
        assert prefix == 0xa1b2
        assert prefix == 41394

    def test_compute_prefix_all_zeros(self):
        """Phash with zeros returns 0."""
        phash = "0000000000000000"
        prefix = compute_phash_prefix(phash)
        assert prefix == 0

    def test_compute_prefix_all_fs(self):
        """Phash with all F's returns max value."""
        phash = "ffffffffffffffff"
        prefix = compute_phash_prefix(phash)
        assert prefix == 0xffff
        assert prefix == 65535

    def test_compute_prefix_none(self):
        """None phash returns None."""
        assert compute_phash_prefix(None) is None

    def test_compute_prefix_empty(self):
        """Empty phash returns None."""
        assert compute_phash_prefix("") is None

    def test_compute_prefix_short(self):
        """Phash shorter than 4 chars returns None."""
        assert compute_phash_prefix("abc") is None

    def test_compute_prefix_invalid_hex(self):
        """Non-hex prefix returns None."""
        assert compute_phash_prefix("zzzz000000000000") is None


class TestPhashPrefixInsertion:
    """Test that phash_prefix is automatically computed on insert."""

    def test_insert_images_computes_prefix(self, tmp_path: Path):
        """insert_images should auto-compute phash_prefix."""
        conn = create_test_db(tmp_path)

        records = [
            {
                "rel_path": "images/test1.jpg",
                "filename": "test1.jpg",
                "phash": "a1b2c3d4e5f60718",
                "discovered_by": "test",
            }
        ]

        count = insert_images(conn, evidence_id=1, records=records)
        assert count == 1

        # Check prefix was computed
        row = conn.execute("SELECT phash, phash_prefix FROM images WHERE id = 1").fetchone()
        assert row["phash"] == "a1b2c3d4e5f60718"
        assert row["phash_prefix"] == 0xa1b2

        conn.close()

    def test_insert_images_null_phash_null_prefix(self, tmp_path: Path):
        """Image without phash should have NULL prefix."""
        conn = create_test_db(tmp_path)

        records = [
            {
                "rel_path": "images/test1.jpg",
                "filename": "test1.jpg",
                "phash": None,
                "discovered_by": "test",
            }
        ]

        insert_images(conn, evidence_id=1, records=records)

        row = conn.execute("SELECT phash, phash_prefix FROM images WHERE id = 1").fetchone()
        assert row["phash"] is None
        assert row["phash_prefix"] is None

        conn.close()

    def test_insert_images_computes_prefix_per_image(self, tmp_path: Path):
        """Each image gets the prefix of its own hash, also in one batch."""
        conn = create_test_db(tmp_path)

        hashes = [
            "a1b2c3d4e5f60718",
            "a1b2c3d4e5f60719",
            "A1B3C3D4E5F6071C",
            "ffffffffffffffff",
            "0000000000000000",
        ] + [f"{i * 1000:04x}{'0' * 12}" for i in range(60)]
        records = [
            {"rel_path": f"img{i}.jpg", "filename": f"img{i}.jpg", "phash": phash, "discovered_by": "test"}
            for i, phash in enumerate(hashes)
        ]
        assert insert_images(conn, evidence_id=1, records=records) == len(hashes)

        rows = conn.execute("SELECT phash, phash_prefix FROM images ORDER BY id").fetchall()
        assert [(row["phash"], row["phash_prefix"]) for row in rows] == [
            (phash, int(phash[:4], 16)) for phash in hashes
        ]

        conn.close()

    def test_prefix_column_index_kept(self, tmp_path: Path):
        """The column and its index stay, although the search no longer reads them (#137)."""
        conn = create_test_db(tmp_path)

        columns = [row["name"] for row in conn.execute("PRAGMA index_info(idx_images_evidence_phash_prefix)")]
        assert columns == ["evidence_id", "phash_prefix"]

        conn.close()
