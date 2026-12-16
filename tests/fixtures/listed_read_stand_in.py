"""The listed read for a stand-in of an evidence file system (issue #227).

The extractors read a file of the evidence with
``extractors._shared.listed_file_read``, which calls
``open_listed_for_stream`` of the file system. A real ``EvidenceFS``
(``MountedFS``, ``tests/fixtures/tsk_stand_in.py``) has it. A stand-in that a
test wrote with ``read_file`` only gets it here: the read by path, through the
``read_file`` of the stand-in, so what the test set up for ``read_file`` (a
content, an error, a record of the paths) still holds.

Usage::

    class FakeFS(ReadsListedByPath):
        def read_file(self, path): ...

    fs = MagicMock()
    fs.read_file.return_value = b"content"
    listed_read_through_read_file(fs)
"""
from __future__ import annotations

from typing import Iterator, Optional, Tuple

from core.evidence_fs import READ_BY_PATH


def _chunks(fs, path: str, chunk_size: int) -> Iterator[bytes]:
    # A generator: like the real read, nothing is read (and no error raised)
    # before the first chunk is asked for
    content = fs.read_file(path)
    for start in range(0, len(content), chunk_size):
        yield content[start:start + chunk_size]


class ReadsListedByPath:
    """Mixin: ``open_listed_for_stream`` that reads by path through ``read_file``."""

    def open_listed_for_stream(
        self,
        path: str,
        *,
        metadata_address: Optional[int] = None,
        size: Optional[int] = None,
        chunk_size: int = 65536,
    ) -> Tuple[str, Iterator[bytes]]:
        return READ_BY_PATH, _chunks(self, path, chunk_size)


def listed_read_through_read_file(mock_fs):
    """Give a ``Mock`` file system the listed read by path through its
    ``read_file``; returns the mock."""
    def open_listed_for_stream(path, *, metadata_address=None, size=None, chunk_size=65536):
        return READ_BY_PATH, _chunks(mock_fs, path, chunk_size)

    mock_fs.open_listed_for_stream.side_effect = open_listed_for_stream
    return mock_fs
