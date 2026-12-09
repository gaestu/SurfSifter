"""Compute Missing Hashes of the Images tab (#164).

The task computes ``compute_phash`` from the stored copy in the case folder
for each image of the evidence without a perceptual hash (NULL or empty),
writes ``phash`` and ``phash_prefix``, leaves every image that has a hash as
it is, writes nothing when the copy is not the stored picture (SHA-256),
counts what it could not compute (copy not found, copy differs, not readable
or too large) and goes on, keeps what it has written on cancel and on an
error, writes one line to the evidence log and records the run in
``process_log``.
"""
from __future__ import annotations

import hashlib
import io
import shutil
import sqlite3
from pathlib import Path

import pytest
from PIL import Image, ImageDraw

from app.data.case_data import CaseDataAccess
from app.features.images.workers import MissingPhashResult, MissingPhashTask
from core.database import EVIDENCE_MIGRATIONS_DIR, DatabaseManager, migrate
from core.database.helpers.images import (
    count_images_without_phash,
    list_images_without_phash,
    set_missing_image_phash,
)
from core.phash import compute_phash, compute_phash_prefix

LABEL = "EVID"
OLD_HASH = "8000000000000000"


def _png(shade: int) -> bytes:
    image = Image.linear_gradient("L").resize((80, 60)).convert("RGB")
    ImageDraw.Draw(image).rectangle((5, 5, 30 + shade, 40), fill=(shade * 3 % 256, 40, 200))
    buffer = io.BytesIO()
    image.save(buffer, "PNG")
    return buffer.getvalue()


class _EvidenceLog:
    def __init__(self):
        self.lines = []

    def log_message(self, message, level="info", extractor="general"):
        self.lines.append((message, level, extractor))


class Case:
    """A case with one evidence and pictures whose copies lie in its folder."""

    def __init__(self, tmp_path: Path):
        self.folder = tmp_path / "case"
        self.folder.mkdir()
        self.db_path = self.folder / "test_surfsifter.sqlite"
        self.manager = DatabaseManager(self.folder, case_db_path=self.db_path)
        case_conn = self.manager.get_case_conn()
        with case_conn:
            case_conn.execute(
                "INSERT INTO cases(case_id, title, created_at_utc) VALUES ('C', 'C', '2026-01-01T00:00:00')"
            )
            self.evidence_id = int(case_conn.execute(
                "INSERT INTO evidences(case_id, label, source_path, added_at_utc) "
                "VALUES (1, ?, 'x.E01', '2026-01-01T00:00:00')", (LABEL,),
            ).lastrowid)
        self.evidence_dir = self.folder / "evidences" / "evid"
        self.case_data = CaseDataAccess(self.folder, db_manager=self.manager)
        self.number = 0

    @property
    def conn(self) -> sqlite3.Connection:
        return self.manager.get_evidence_conn(self.evidence_id, LABEL)

    def add(self, source: str, rel_path: str, data=None, phash=None, subdir="", sha256=None) -> int:
        """An image row; ``data`` is written as its copy (below ``subdir``).

        The row's ``sha256`` is that of ``data`` unless one is given."""
        self.number += 1
        if sha256 is None:
            sha256 = hashlib.sha256(data).hexdigest() if data is not None else f"{self.number:064x}"
        if data is not None:
            path = self.evidence_dir / subdir / rel_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        conn = self.conn
        image_id = conn.execute(
            "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, phash_prefix, "
            "first_discovered_by, notes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'kept')",
            (self.evidence_id, rel_path, Path(rel_path).name, f"{self.number:032x}", sha256,
             phash, compute_phash_prefix(phash), source),
        ).lastrowid
        conn.commit()
        return int(image_id)

    def row(self, image_id: int) -> tuple:
        """Read with a connection of its own: what is committed."""
        db = self.manager.evidence_db_path(self.evidence_id, LABEL, create_dirs=False)
        with sqlite3.connect(db) as conn:
            return tuple(conn.execute(
                "SELECT phash, phash_prefix, notes FROM images WHERE id = ?", (image_id,)
            ).fetchone())

    def process_log(self) -> list:
        """The process_log rows of the evidence database, as committed."""
        db = self.manager.evidence_db_path(self.evidence_id, LABEL, create_dirs=False)
        with sqlite3.connect(db) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(row) for row in conn.execute(
                "SELECT evidence_id, task, command, exit_code, stdout, stderr, extractor_name, "
                "status, started_at_utc, finished_at_utc FROM process_log ORDER BY id"
            )]

    def run(self, task: MissingPhashTask):
        results, errors = [], []
        task.signals.result.connect(results.append)
        task.signals.error.connect(lambda error, _tb: errors.append(error))
        task.run()
        return results, errors

    def close(self):
        self.manager.close_all()


@pytest.fixture
def case(tmp_path):
    case = Case(tmp_path)
    yield case
    case.close()


def test_computes_the_missing_hashes_and_counts_what_it_cannot(case, tmp_path):
    picture_a, picture_b, picture_c = _png(1), _png(20), _png(40)
    # copies below the folder of their source, found as the previews find them
    a = case.add("cache_simple:0.5.0:run1", "run1/carved_images/a.png", picture_a, subdir="cache_simple")
    b = case.add("filesystem_images", "partition_1/b.png", picture_b, phash="",
                 subdir="filesystem_images/extracted")
    has_hash = case.add("cache_blockfile", "run1/carved_images/c.png", picture_c, phash="0123456789abcdef",
                        subdir="cache_simple")
    missing = case.add("cache_appcache", "run1/carved_images/gone.png")
    unreadable = case.add("foremost_carver", "jpg/broken.jpg", b"\xff\xd8 not a picture", subdir="foremost_carver")
    # a later run put another picture at the path of the row: SHA-256 differs
    replaced = case.add("foremost_carver", "png/00000001.png", _png(60), subdir="foremost_carver",
                        sha256=hashlib.sha256(_png(61)).hexdigest())
    # no SHA-256 to compare
    no_sha = case.add("foremost_carver", "png/00000002.png", _png(62), subdir="foremost_carver", sha256="")
    # a copy outside the evidence folder is not read
    (tmp_path / "outside.png").write_bytes(picture_a)
    outside = case.add("cache_simple", "../../../outside.png")
    log = _EvidenceLog()

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id, log))

    assert errors == []
    assert results == [MissingPhashResult(total=7, computed=2, not_found=2, differs=2, not_readable=1)]
    expected_a = compute_phash(io.BytesIO(picture_a))
    expected_b = compute_phash(io.BytesIO(picture_b))
    assert case.row(a) == (expected_a, int(expected_a[:4], 16), "kept")
    assert case.row(b) == (expected_b, int(expected_b[:4], 16), "kept")
    # an image with a hash is not changed, though its copy gives another
    assert case.row(has_hash) == ("0123456789abcdef", 0x0123, "kept")
    assert compute_phash(io.BytesIO(picture_c)) != "0123456789abcdef"
    for image_id in (missing, unreadable, outside, replaced, no_sha):
        assert case.row(image_id) == (None, None, "kept")
    assert log.lines == [(
        "Compute Missing Hashes: 7 images without a perceptual hash; computed 2, copy not found 2, "
        "copy differs 2, not readable or too large 1", "info", "images",
    )]
    assert count_images_without_phash(case.conn, case.evidence_id) == 5
    [record] = case.process_log()
    assert record["evidence_id"] == case.evidence_id
    assert record["task"] == "compute_missing_phash"
    assert record["command"] == "images=7"
    assert record["exit_code"] == 0
    assert record["stdout"] == log.lines[0][0]
    assert record["stderr"] is None
    # not an extractor's run, no status of an ingestion (as hash_check)
    assert record["extractor_name"] is None and record["status"] is None
    assert record["started_at_utc"] and record["finished_at_utc"]


def test_a_copy_that_is_another_picture_gets_no_hash(case):
    """The row holds the SHA-256 of picture X, its copy is picture Y."""
    picture_x, picture_y = _png(7), _png(70)
    image_id = case.add("filesystem_images", "partition_1/00000001.png", picture_y,
                        subdir="filesystem_images/extracted",
                        sha256=hashlib.sha256(picture_x).hexdigest().upper())
    picture_z = _png(71)
    same = case.add("filesystem_images", "partition_1/00000002.png", picture_z,
                    subdir="filesystem_images/extracted",
                    sha256=hashlib.sha256(picture_z).hexdigest().upper())

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert errors == []
    # the letter case of the stored SHA-256 does not matter
    assert results == [MissingPhashResult(total=2, computed=1, differs=1)]
    assert case.row(image_id) == (None, None, "kept")
    assert case.row(same)[0] == compute_phash(io.BytesIO(picture_z))
    assert "1 image: the copy in the case folder is not the stored picture" in results[0].message()


def test_a_path_that_cannot_be_checked_does_not_end_the_run(case):
    """A stored name of more than 255 bytes: is_file() raises ENAMETOOLONG."""
    too_long = case.add("cache_simple", "run1/carved_images/" + "x" * 300 + ".png")
    good = case.add("cache_simple", "run1/carved_images/good.png", _png(4), subdir="cache_simple")
    nul = case.add("cache_simple", "run1/carved_images/a\x00b.png")

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert errors == []
    assert results == [MissingPhashResult(total=3, computed=1, not_found=2)]
    assert case.row(good)[0] == compute_phash(io.BytesIO(_png(4)))
    assert case.row(too_long)[0] is None and case.row(nul)[0] is None
    assert "(or its path could not be checked)" in results[0].message()


class _FailingRead:
    """A file whose read fails after it was opened (an I/O error)."""

    def __init__(self, fh):
        self._fh = fh

    def read(self, *_args):
        raise OSError(5, "Input/output error")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._fh.close()
        return False


@pytest.mark.parametrize("where", ["open", "read"])
def test_a_copy_that_cannot_be_read_does_not_end_the_run(case, monkeypatch, where):
    first = case.add("cache_simple", "1.png", _png(1), subdir="cache_simple")
    second = case.add("cache_simple", "2.png", _png(2), subdir="cache_simple")
    original = Path.open

    def open_copy(self, *args, **kwargs):
        if self.name != "1.png":
            return original(self, *args, **kwargs)
        if where == "open":
            raise PermissionError(13, "Permission denied", str(self))
        return _FailingRead(original(self, *args, **kwargs))

    monkeypatch.setattr(Path, "open", open_copy)

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert errors == []
    assert results == [MissingPhashResult(total=2, computed=1, not_readable=1)]
    assert case.row(first)[0] is None
    assert case.row(second)[0] == compute_phash(io.BytesIO(_png(2)))


def test_the_copy_is_not_read_into_memory_as_a_whole(case, monkeypatch):
    """The SHA-256 is computed in chunks of 1 MiB and the hash from the same open file."""
    picture = _png(5) + b"\0" * (3 << 20)  # a PNG with 3 MiB after its end
    image_id = case.add("filesystem_images", "partition_1/big.png", picture, subdir="filesystem_images/extracted")
    original = Path.open
    reads = []

    class Recording:
        def __init__(self, fh):
            self._fh = fh

        def read(self, size=-1):
            assert 0 < size <= 1 << 20, "the copy is read as a whole"
            reads.append(size)
            return self._fh.read(size)

        def __getattr__(self, name):
            return getattr(self._fh, name)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self._fh.close()
            return False

    def open_copy(self, *args, **kwargs):
        fh = original(self, *args, **kwargs)
        return Recording(fh) if self.name == "big.png" else fh

    def read_bytes(self):
        pytest.fail(f"read_bytes of {self}")

    monkeypatch.setattr(Path, "open", open_copy)
    monkeypatch.setattr(Path, "read_bytes", read_bytes)

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert errors == []
    assert results == [MissingPhashResult(total=1, computed=1)]
    assert len(reads) >= 4
    assert case.row(image_id)[0] == compute_phash(io.BytesIO(picture))


def test_an_image_without_a_stored_sha256_differs_and_its_copy_is_not_read(case, monkeypatch):
    """An image whose copy is found and that has no stored SHA-256 is counted
    as differing; its copy is not opened."""
    image_id = case.add("filesystem_images", "partition_1/a.png", _png(6), subdir="filesystem_images/extracted",
                        sha256="")
    opened = []
    original = Path.open

    def open_copy(self, *args, **kwargs):
        opened.append(self.name)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_copy)

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert errors == []
    assert results == [MissingPhashResult(total=1, differs=1)]
    assert "a.png" not in opened
    assert case.row(image_id) == (None, None, "kept")


def test_a_picture_over_the_pixel_limit_is_counted_as_not_readable(case, monkeypatch):
    import core.phash

    image_id = case.add("cache_simple", "big.png", _png(3), subdir="cache_simple")
    monkeypatch.setattr(core.phash, "DEFAULT_MAX_IMAGE_PIXELS", 100)

    results, _errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert results == [MissingPhashResult(total=1, not_readable=1)]
    assert case.row(image_id) == (None, None, "kept")


def test_nothing_to_compute(case):
    case.add("filesystem_images", "a.png", _png(5), phash="ffffffffffffffff")
    log = _EvidenceLog()

    results, _errors = case.run(MissingPhashTask(case.case_data, case.evidence_id, log))

    assert results == [MissingPhashResult(total=0)]
    assert results[0].message() == "No image of this evidence is without a perceptual hash."
    assert len(log.lines) == 1


def test_cancel_keeps_the_hashes_written_before(case, monkeypatch):
    ids = [case.add("cache_simple", f"{n}.png", _png(n), subdir="cache_simple") for n in range(3)]
    log = _EvidenceLog()
    task = MissingPhashTask(case.case_data, case.evidence_id, log)
    original = case.case_data.resolve_image_path
    calls = []

    def resolve_then_cancel(*args, **kwargs):
        calls.append(args)
        task.cancel()  # Cancel pressed while the first image is computed
        return original(*args, **kwargs)

    monkeypatch.setattr(case.case_data, "resolve_image_path", resolve_then_cancel)

    results, errors = case.run(task)

    assert errors == []
    assert len(calls) == 1
    assert results == [MissingPhashResult(total=3, computed=1, cancelled=True)]
    assert case.row(ids[0])[0] == compute_phash(io.BytesIO(_png(0)))
    assert case.row(ids[1])[0] is None and case.row(ids[2])[0] is None
    assert log.lines[0][0].endswith(
        "computed 1, copy not found 0, copy differs 0, not readable or too large 0; cancelled"
    )
    assert results[0].message() == (
        "Cancelled. The perceptual hash of 1 of 3 images was computed before; these hashes are kept."
    )
    [record] = case.process_log()
    assert (record["task"], record["command"], record["exit_code"]) == ("compute_missing_phash", "images=3", 1)
    assert record["stdout"] == log.lines[0][0]
    assert record["stderr"] == "cancelled"
    assert record["finished_at_utc"]


def test_an_error_keeps_the_hashes_written_before(case, monkeypatch):
    import core.database.helpers.images as helpers

    ids = [case.add("cache_simple", f"{n}.png", _png(n), subdir="cache_simple") for n in range(2)]
    log = _EvidenceLog()
    written = []

    def fail_second(conn, evidence_id, image_id, phash):
        if written:
            raise sqlite3.OperationalError("database is locked")
        written.append(image_id)
        return set_missing_image_phash(conn, evidence_id, image_id, phash)

    monkeypatch.setattr(helpers, "set_missing_image_phash", fail_second)

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id, log))

    assert results == []
    assert errors == ["database is locked"]
    assert case.row(ids[0])[0] == compute_phash(io.BytesIO(_png(0)))
    assert case.row(ids[1])[0] is None
    assert log.lines[0][0] == (
        "Compute Missing Hashes: 2 images without a perceptual hash; computed 1, copy not found 0, "
        "copy differs 0, not readable or too large 0; stopped by an error: database is locked"
    )
    [record] = case.process_log()
    assert (record["task"], record["command"], record["exit_code"]) == ("compute_missing_phash", "images=2", 1)
    assert record["stdout"] == log.lines[0][0]
    assert record["stderr"] == "database is locked"
    assert record["finished_at_utc"]


def test_a_failed_finalize_does_not_hide_the_error(case, monkeypatch):
    """The process_log row cannot be finalized either: the first error is reported."""
    import core.database
    import core.database.helpers.images as helpers

    case.add("cache_simple", "0.png", _png(0), subdir="cache_simple")

    def locked(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")

    def finalize_fails(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(helpers, "set_missing_image_phash", locked)
    monkeypatch.setattr(core.database, "finalize_process_log", finalize_fails)
    log = _EvidenceLog()

    results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id, log))

    assert results == []
    assert errors == ["database is locked"]
    assert log.lines[0][0].endswith("; stopped by an error: database is locked")
    [record] = case.process_log()
    assert record["exit_code"] is None and record["finished_at_utc"] is None


def test_a_hash_written_in_the_meantime_is_not_replaced(case, monkeypatch):
    """Between reading the list and writing, another writer gave the image a hash."""
    image_id = case.add("cache_simple", "a.png", _png(2), subdir="cache_simple")
    original = case.case_data.resolve_image_path
    db = case.manager.evidence_db_path(case.evidence_id, LABEL, create_dirs=False)

    def resolve_after_other_writer(*args, **kwargs):
        with sqlite3.connect(db) as other:
            other.execute("UPDATE images SET phash = 'aaaaaaaaaaaaaaaa', phash_prefix = 43690 WHERE id = ?",
                          (image_id,))
        return original(*args, **kwargs)

    monkeypatch.setattr(case.case_data, "resolve_image_path", resolve_after_other_writer)

    results, _errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

    assert results == [MissingPhashResult(total=1, skipped=1)]
    assert case.row(image_id) == ("aaaaaaaaaaaaaaaa", 43690, "kept")


def test_the_message_names_every_count(case):
    result = MissingPhashResult(total=12, computed=6, not_found=1, differs=2, not_readable=2, skipped=1)

    assert result.message() == (
        "Computed the perceptual hash of 6 of 12 images.\n\n"
        "1 image: the copy was not found in the case folder (or its path could not be checked).\n\n"
        "2 images: the copy in the case folder is not the stored picture "
        "(its SHA-256 differs, or the image has no SHA-256 to compare).\n\n"
        "2 images: the copy could not be read, could not be read as a picture, or is too large.\n\n"
        "1 image: given a hash or removed by other work in the meantime; not changed."
    )


# ------------------------------------------------------------------ helpers
def test_the_helpers_take_only_images_without_a_hash(case):
    without = case.add("cache_simple", "a.png")
    empty = case.add("cache_simple", "b.png", phash="")
    with_hash = case.add("cache_simple", "c.png", phash="0f0f0f0f0f0f0f0f")
    conn = case.conn

    assert count_images_without_phash(conn, case.evidence_id) == 2
    rows = list_images_without_phash(conn, case.evidence_id)
    assert [row["id"] for row in rows] == [without, empty]
    assert set(rows[0]) == {"id", "rel_path", "first_discovered_by", "sha256"}
    assert set_missing_image_phash(conn, case.evidence_id, with_hash, "ffffffffffffffff") is False
    assert set_missing_image_phash(conn, case.evidence_id, empty, "abcdabcdabcdabcd") is True
    conn.commit()
    assert case.row(with_hash) == ("0f0f0f0f0f0f0f0f", 0x0f0f, "kept")
    assert case.row(empty) == ("abcdabcdabcdabcd", 0xabcd, "kept")
    # another evidence's id does not match
    assert set_missing_image_phash(conn, case.evidence_id + 1, without, "abcdabcdabcdabcd") is False


# ------------------------------------------------- upgrade, then recalculation
def test_after_the_upgrade_the_recalculation_restores_the_hashes(tmp_path):
    """A case of an older version: the Chromium Cache row holds a hash of the
    old method. Opening empties it (the migration of #164); the recalculation
    computes it again from the stored copy, with the method of every other
    source. A row of another source keeps its hash throughout."""
    case = Case(tmp_path)
    try:
        db = case.manager.evidence_db_path(case.evidence_id, LABEL)
        old = sqlite3.connect(db)
        version = int(next(EVIDENCE_MIGRATIONS_DIR.glob("*_chromium_cache_phash_method.sql")).name.split("_", 1)[0])
        previous = tmp_path / "before"
        previous.mkdir()
        for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
            if int(path.name.split("_", 1)[0]) < version:
                shutil.copy(path, previous / path.name)
        migrate(old, migrations_dir=previous)
        picture = _png(9)
        copy = case.evidence_dir / "cache_simple" / "run1" / "carved_images" / "p.png"
        copy.parent.mkdir(parents=True)
        copy.write_bytes(picture)
        old.execute(
            "INSERT INTO images (id, evidence_id, rel_path, filename, sha256, phash, phash_prefix, first_discovered_by) "
            "VALUES (1, ?, 'run1/carved_images/p.png', 'p.png', ?, ?, ?, 'cache_simple')",
            (case.evidence_id, hashlib.sha256(picture).hexdigest(), OLD_HASH, int(OLD_HASH[:4], 16)),
        )
        old.execute(
            "INSERT INTO images (id, evidence_id, rel_path, filename, sha256, phash, phash_prefix, first_discovered_by) "
            "VALUES (2, ?, 'x.png', 'x.png', 'bb', '1111111111111111', 4369, 'filesystem_images')",
            (case.evidence_id,),
        )
        old.commit()
        old.close()

        # Opened as the application opens it: migrated
        assert count_images_without_phash(case.conn, case.evidence_id) == 1
        assert case.case_data.count_images_without_phash(case.evidence_id) == 1
        assert case.row(1)[:2] == (None, None)

        results, errors = case.run(MissingPhashTask(case.case_data, case.evidence_id))

        assert errors == []
        assert results == [MissingPhashResult(total=1, computed=1)]
        expected = compute_phash(io.BytesIO(picture))
        assert expected != OLD_HASH
        assert case.row(1)[:2] == (expected, int(expected[:4], 16))
        assert case.row(2)[:2] == ("1111111111111111", 4369)
        assert case.case_data.count_images_without_phash(case.evidence_id) == 0
    finally:
        case.close()
