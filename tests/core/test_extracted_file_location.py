"""Open Extracted File finds the file of an inventory row (#174), also after a move."""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from core.extracted_paths import extracted_file_location
from core.output_paths import OutputPathError


@pytest.fixture
def evidence_dir(tmp_path) -> Path:
    folder = tmp_path / "Case 1" / "evidences" / "laptop"
    (folder / "chromium_history").mkdir(parents=True)
    (folder / "chromium_history" / "chrome_Default_History").write_bytes(b"x")
    (folder / "cache_firefox" / "20260101_run" / "entries").mkdir(parents=True)
    (folder / "cache_firefox" / "20260101_run" / "entries" / "ABC").write_bytes(b"x")
    return folder


def test_a_row_relative_to_the_evidence_folder(evidence_dir):
    path = extracted_file_location(evidence_dir, "chromium_history/chrome_Default_History")
    assert path == evidence_dir / "chromium_history" / "chrome_Default_History"


def test_an_absolute_row_of_an_earlier_version_after_a_move(evidence_dir, tmp_path):
    stored = str(evidence_dir / "chromium_history" / "chrome_Default_History")
    moved = tmp_path / "elsewhere" / "Case 1 (moved)"
    moved.parent.mkdir()
    shutil.move(str(tmp_path / "Case 1"), str(moved))
    moved_evidence = moved / "evidences" / "laptop"

    path = extracted_file_location(moved_evidence, stored)

    assert path == moved_evidence / "chromium_history" / "chrome_Default_History"
    assert path.exists()


def test_a_row_relative_to_its_output_folder_written_by_an_earlier_version(evidence_dir):
    path = extracted_file_location(evidence_dir, "20260101_run/entries/ABC")
    assert path == evidence_dir / "cache_firefox" / "20260101_run" / "entries" / "ABC"
    assert extracted_file_location(evidence_dir, "chrome_Default_History").exists()


def test_a_file_in_two_output_folders_is_not_guessed(evidence_dir):
    (evidence_dir / "cache_firefox" / "chrome_Default_History").write_bytes(b"y")
    path = extracted_file_location(evidence_dir, "chrome_Default_History")
    assert not path.exists()


def test_a_missing_file_gives_the_path_for_the_message(evidence_dir):
    path = extracted_file_location(evidence_dir, "chromium_history/gone")
    assert path == evidence_dir / "chromium_history" / "gone"
    assert not path.exists()


def test_a_path_out_of_the_evidence_folder_is_refused(evidence_dir):
    with pytest.raises(OutputPathError):
        extracted_file_location(evidence_dir, "../../outside")


def test_an_old_firefox_cache_row_holds_the_file_name_only(evidence_dir):
    # Firefox Cache stored the name; the copy is in <output folder>/<run id>/
    (evidence_dir / "cache_firefox" / "20260101_run" / "0123ABCD").write_bytes(b"x")
    path = extracted_file_location(evidence_dir, "0123ABCD", "20260101_run")
    assert path == evidence_dir / "cache_firefox" / "20260101_run" / "0123ABCD"
    # Without the run id it is not found; a run id that is a path is not used
    assert not extracted_file_location(evidence_dir, "0123ABCD").exists()
    assert not extracted_file_location(evidence_dir, "0123ABCD", "../20260101_run").exists()
