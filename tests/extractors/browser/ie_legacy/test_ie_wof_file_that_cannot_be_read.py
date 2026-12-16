"""A file stored compressed by Windows (WOF) whose content cannot be read (issue #227).

Since the IE / Edge Legacy extractors read through ``listed_file_read``, a
read can also end with ``core.wof.WofError``, which is not an ``OSError``.
Classic History and Edge Container give a failed read an entry under
``files`` with the reason; a WOF error gets the same entry, not only a note.
"""
from __future__ import annotations

from core.wof import WofError
from extractors.browser.ie_legacy.classic_history.extractor import IEClassicHistoryExtractor
from extractors.browser.ie_legacy.edge_container.extractor import LegacyEdgeContainerExtractor
from tests.fixtures.file_list_discovery import mock_callbacks

REASON = "the compressed data of chunk 3 cannot be read"


class UnreadableFS:
    """A file system whose listed read ends with ``error``."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
        def chunks():
            raise self.error
            yield b""  # pragma: no cover

        return "path", chunks()


def test_classic_history_gives_the_file_an_entry_with_the_reason(tmp_path):
    entry = IEClassicHistoryExtractor()._extract_file(
        UnreadableFS(WofError(REASON)),
        {"logical_path": "/Users/a/AppData/Local/Microsoft/Windows/History/History.IE5/index.dat", "user": "a"},
        tmp_path, mock_callbacks(),
    )

    assert (entry["copy_status"], entry["error"], entry["extracted_path"]) == ("read_error", REASON, None)
    assert list(tmp_path.iterdir()) == []


def test_edge_container_gives_the_file_an_entry_with_the_reason(tmp_path):
    info = {"logical_path": "/Users/a/AppData/Local/Packages/Edge/History/container.dat", "user": "a"}

    entry = LegacyEdgeContainerExtractor()._extract_file(
        UnreadableFS(WofError(REASON)), info, tmp_path, mock_callbacks(),
    )

    assert (entry["copy_status"], entry["error"], entry["extracted_path"]) == ("failed", REASON, None)
    # The note of a file without data blocks does not describe it
    assert "notes" not in entry
    assert list(tmp_path.iterdir()) == []


def test_edge_container_keeps_the_note_of_a_file_without_data(tmp_path):
    info = {"logical_path": "/Users/a/AppData/Local/Packages/Edge/History/container.dat", "user": "a"}

    entry = LegacyEdgeContainerExtractor()._extract_file(
        UnreadableFS(OSError("Invalid file offset")), info, tmp_path, mock_callbacks(),
    )

    assert (entry["copy_status"], entry["error"]) == ("failed", "sparse_or_deleted_file")
    assert "no readable data blocks" in entry["notes"]
