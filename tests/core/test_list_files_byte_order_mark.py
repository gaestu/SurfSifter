"""A byte order mark at the start of a list file is ignored (#235).

Notepad ("UTF-8 with BOM"), Excel ("CSV UTF-8") and Windows PowerShell write
U+FEFF at the start of a file, and ``strip()`` does not remove it. The first
line kept it: a pattern or a hash that matched nothing, a comment that became
a pattern, and metadata that was not seen, so that a list of regular
expressions was read as a list of wildcard patterns.

Every reader of a list file gives the same for a file with the mark as for
the same file without it. The two readers of the Preferences dialog are in
``tests/gui/app/test_list_import_byte_order_mark.py``.
"""
from __future__ import annotations

import codecs
import hashlib
from pathlib import Path

import pytest

from core.matching import ConflictPolicy, ReferenceListManager, URLMatcher

BOM = codecs.BOM_UTF8
MARK = "\ufeff"
MD5 = "D41D8CD98F00B204E9800998ECF8427E"
HASHES = {MD5.lower(), "a" * 64}

METADATA_FIRST = "# NAME: Casinos\n# REGEX: true\n# TYPE: {type}\n\ncasino[0-9]+\npoker\n"
REGEX_FIRST = "# REGEX: true\ncasino[0-9]+\npoker\n"
PATTERN_FIRST = "casino\npoker\n"
COMMENT_FIRST = "# my list\ncasino\npoker\n"
TEXTS = [METADATA_FIRST, REGEX_FIRST, PATTERN_FIRST, COMMENT_FIRST]
TEXT_IDS = ["metadata-first", "regex-first", "pattern-first", "comment-first"]


@pytest.fixture
def manager(tmp_path: Path) -> ReferenceListManager:
    return ReferenceListManager(tmp_path / "reference_lists")


def _store(manager: ReferenceListManager, list_type: str, text: str) -> None:
    """The same list twice in the folder of the lists: ``plain`` and ``marked``."""
    folder = manager.base_path / f"{list_type}s"
    content = text.format(type=list_type).encode("utf-8")
    (folder / "plain.txt").write_bytes(content)
    (folder / "marked.txt").write_bytes(BOM + content)


@pytest.mark.parametrize("text", TEXTS, ids=TEXT_IDS)
@pytest.mark.parametrize("list_type", ["filelist", "urllist"])
def test_patterns_metadata_and_regex_flag(manager, list_type, text):
    _store(manager, list_type, text)
    load = manager.load_filelist if list_type == "filelist" else manager.load_urllist

    patterns, is_regex = load("marked")

    assert (patterns, is_regex) == load("plain")
    assert patterns[-1] == "poker" and len(patterns) == 2
    assert is_regex is ("REGEX" in text)
    assert manager.get_metadata(list_type, "marked") == manager.get_metadata(list_type, "plain")
    assert manager.read_list_text(list_type, "marked") == manager.read_list_text(list_type, "plain")


@pytest.mark.parametrize("text", TEXTS, ids=TEXT_IDS)
def test_url_matcher(manager, text):
    _store(manager, "urllist", text)
    matcher = URLMatcher(None, 1)

    marked = matcher.load_list(manager.urllists_dir / "marked.txt")

    assert marked == matcher.load_list(manager.urllists_dir / "plain.txt")
    assert marked == manager.load_urllist("plain")


@pytest.mark.parametrize("first", ["", "# NAME: Known files\n"], ids=["hash-first", "metadata-first"])
def test_hash_list_and_its_version(manager, first):
    text = f"{first}{MD5}\n{'a' * 64}\n"
    _store(manager, "hashlist", text)

    hashes, version = manager.load_hashlist_with_version("marked")

    assert hashes == manager.load_hashlist("marked") == manager.load_hashlist("plain") == HASHES
    # The version is the SHA-256 of the bytes of the file, with the mark
    assert version == hashlib.sha256(BOM + text.encode("utf-8")).hexdigest()
    assert manager.load_hashlist_with_version("plain")[1] == hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert manager.get_metadata("hashlist", "marked") == manager.get_metadata("hashlist", "plain")
    assert manager.read_list_text("hashlist", "marked") == text


def test_folder_import_of_url_lists(manager, tmp_path):
    """The import writes a header before the patterns: the mark must not get into the file."""
    source = tmp_path / "source"
    source.mkdir()
    (source / "plain_text.txt").write_bytes(BOM + COMMENT_FIRST.encode("utf-8"))
    (source / "with_metadata.txt").write_bytes(BOM + METADATA_FIRST.format(type="urllist").encode("utf-8"))

    results = manager.import_urllist_batch(sorted(source.iterdir()), ConflictPolicy.SKIP)

    assert [result.status for result in results] == ["imported", "imported"]
    assert manager.load_urllist("plain_text") == (["casino", "poker"], False)
    assert MARK not in (manager.urllists_dir / "plain_text.txt").read_text(encoding="utf-8")
    # Its own metadata is seen, so the file is copied as it is
    assert manager.load_urllist("with_metadata") == (["casino[0-9]+", "poker"], True)
    assert manager.get_metadata("urllist", "with_metadata")["NAME"] == "Casinos"


@pytest.mark.parametrize("content", [BOM, BOM + b"# only a comment\n"], ids=["mark-only", "comment-only"])
def test_a_file_without_an_entry_is_refused(manager, tmp_path, content):
    """The mark, or a comment behind it, is no entry."""
    path = tmp_path / "empty.txt"
    path.write_bytes(content)

    assert [r.status for r in manager.import_urllist_batch([path])] == ["error"]
    assert [r.status for r in manager.import_hashlist_batch([path])] == ["error"]


def test_only_a_mark_at_the_start_is_ignored(manager):
    """U+FEFF anywhere else is a character of the line, as before."""
    (manager.filelists_dir / "inside.txt").write_text(f"a.exe\n{MARK}b.exe\n", encoding="utf-8")

    assert manager.load_filelist("inside") == (["a.exe", f"{MARK}b.exe"], False)
