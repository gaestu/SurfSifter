"""Output paths that are built from names of the evidence or of the network.

One rule for every place that writes a file whose name or folder comes from
outside (a file name or path of the evidence, a user or profile name taken
from a path, a host name or file name of a URL, a name from an imported
package):

- **Naming** (``safe_name``, ``safe_relative_path``): every part of the path
  is one file name that is usable on every platform. A part cannot be ``.``
  or ``..`` and holds no path separator, so the path cannot leave its folder.
  A name that is usable as it is stays unchanged.
- **Containment** (``contained_path``): the finished path is resolved and
  must lie below the output folder. This is checked even though the naming
  rule already makes it so.
- **No two sources in one file, no source in a file of the tool**
  (``OutputNames``): the destinations of one run are reserved. A second
  source that would get the same file is refused (``claim``) or gets a
  numbered name (``unique``, for a folder of files ``unique_folder``); a
  name that the tool writes itself in that folder (a manifest, a cache
  folder) is never given to a source.

``contained_path`` and ``OutputNames`` resolve links: a folder below the
output folder that is a link to another place counts as outside, and a link
to a file inside the folder counts as that file. ``OutputNames`` resolves a
folder once, when the first file is reserved in it: it guards against what
is in the output folder when a run starts, not against a folder that is
replaced by a link during the run (the application creates no links there).

Names are compared without case and in one Unicode form: on a file system
that ignores case or normalises names, both would be the same file.
"""
from __future__ import annotations

import fnmatch
import hashlib
import os
import re
import threading
import unicodedata
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Iterable, List, Optional, Union

__all__ = [
    "OutputNames",
    "OutputPathError",
    "contained_path",
    "name_key",
    "safe_name",
    "safe_relative_path",
]


class OutputPathError(ValueError):
    """A destination that must not be written: outside the folder, or taken."""


# Names Windows reserves for devices, with or without an extension
_RESERVED_NAMES = frozenset(
    ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"]
    + [f"COM{n}" for n in "123456789¹²³"]
    + [f"LPT{n}" for n in "123456789¹²³"]
)

# A name without a character that safe_name replaces, and without a dot or
# space at its end
_PLAIN_NAME = re.compile(r'[^/\\:*?"<>|\x00-\x1f]*[^/\\:*?"<>|\x00-\x1f. ]\Z')

# The end that safe_name gives a changed name
_CHANGED_NAME_END = re.compile(r"~[0-9a-f]{8}$")


def safe_name(text: Any, max_bytes: int = 120) -> str:
    """
    Make a name from the evidence usable as one part of an output path.

    A name that is usable as it is stays unchanged. Otherwise:

    - path separators, control characters and characters that are not allowed
      in file names on Windows become ``_``;
    - dots and spaces at the end are removed, so a name of dots only (``.``,
      ``..``) cannot leave the output folder;
    - a name Windows reserves for a device (``NUL``, ``COM1.txt``) gets a
      ``_`` in front;
    - a name longer than ``max_bytes`` bytes (UTF-8) is cut.

    A changed name gets ``~`` and eight hex characters of the SHA-256 of the
    original name at its end, so two different names of the evidence do not
    become the same output name. A name of the evidence that already ends
    like that gets the ending too: it could otherwise equal the changed name
    of another file. The source path stays unchanged in the manifest.
    """
    original = str(text)
    # Most names are usable as they are: decided without the steps below
    if (
        original.isascii()
        and len(original) <= max_bytes
        and _PLAIN_NAME.match(original)
        and original.split(".", 1)[0].rstrip(" ").upper() not in _RESERVED_NAMES
        and not _CHANGED_NAME_END.search(original)
    ):
        return original
    name = "".join(
        "_" if (ch in '/\\:*?"<>|' or ord(ch) < 32) else ch
        for ch in original
    ).rstrip(". ")
    if not name:
        name = "_"
    if name.split(".", 1)[0].rstrip(" ").upper() in _RESERVED_NAMES:
        name = "_" + name

    # Cut by bytes: the limit of a file system is in bytes, not characters
    kept = []
    size = 0
    for ch in name:
        size += len(ch.encode("utf-8", "surrogatepass"))
        if size > max_bytes:
            break
        kept.append(ch)
    name = "".join(kept).rstrip(". ") or "_"

    if name != original or _CHANGED_NAME_END.search(name):
        digest = hashlib.sha256(original.encode("utf-8", "surrogatepass")).hexdigest()[:8]
        name = f"{name}~{digest}"
    return name


def safe_relative_path(path: Any, max_bytes: int = 120) -> str:
    """
    Make a path of several parts from the evidence usable below an output folder.

    The path is split at ``/`` and ``\\``; empty parts (a leading separator,
    a doubled one) are dropped; every part goes through ``safe_name``. The
    result has ``/`` between its parts, is never absolute and has no ``.`` or
    ``..`` part. A path of usable names stays unchanged.

    Raises:
        OutputPathError: the path has no part (empty, or separators only).
    """
    parts = [part for part in re.split(r"[/\\]", str(path)) if part]
    if not parts:
        raise OutputPathError("the path from the evidence is empty")
    return "/".join(safe_name(part, max_bytes) for part in parts)


def contained_path(root: Union[str, Path], relative: Union[str, PurePosixPath, Path]) -> Path:
    """
    Join ``relative`` to ``root`` and make sure the result lies below ``root``.

    Returns ``root / relative`` with ``root`` as it was given (not resolved,
    so that it can be compared with other paths below the same ``root``).
    Raises ``OutputPathError`` for a path that is the folder itself or lies
    outside of it (an absolute path, ``..`` parts, a link that leads out).
    """
    _resolved_below(Path(root).resolve(), relative)
    return Path(root) / str(relative)


def _resolved_below(resolved_root: Path, relative: Union[str, PurePosixPath, Path]) -> Path:
    """The resolved destination; raises if it is not below ``resolved_root``."""
    dest_path = (resolved_root / str(relative)).resolve()
    if dest_path == resolved_root or resolved_root not in dest_path.parents:
        raise OutputPathError("the copy would be written outside the output folder")
    return dest_path


def name_key(text: str) -> str:
    """
    The form in which two output names are compared.

    Two names with the same key can be the same file on a file system that
    ignores case or normalises names: one Unicode form (NFC), and every
    character as its single upper-case character. So "a" and "A" are equal,
    and so are the letters that have the same upper-case letter ("s" and
    the long s, "i" and the dotless i). Not casefold(): it also makes names
    equal that every file system keeps apart ("strasse" and "straße").
    """
    if text.isascii():
        return text.upper()
    chars = []
    for ch in unicodedata.normalize("NFC", text).lower():
        upper = ch.upper()
        chars.append(upper if len(upper) == 1 else ch)
    return "".join(chars)


_key = name_key


class OutputNames:
    """
    The destinations of one run below one output folder.

    Args:
        root: The output folder. It need not exist yet.
        own_names: What the tool writes there itself, relative to ``root``
            with ``/`` between parts, as patterns of ``fnmatch`` (for example
            ``"manifest.json"``, ``"manifest.part-*.jsonl"``,
            ``"thumbnails"``). A source never gets such a name, and nothing
            is put below it.

    May be used from several threads.
    """

    # How often a name is changed before the search for a free one is given up
    _MAX_OWN_STEPS = 8
    _MAX_NUMBER = 100_000
    _MAX_FOLDER_CACHE = 50_000

    def __init__(self, root: Union[str, Path], own_names: Iterable[str] = ()) -> None:
        self.root = Path(root)
        self._resolved_root = self.root.resolve()
        self._own = [_key(pattern) for pattern in own_names]
        self._used: Dict[str, str] = {}
        self._folders: Dict[str, int] = {}  # folders that hold a reserved file
        self._next_number: Dict[str, int] = {}  # where the search for a free number goes on
        self._folder_cache: Dict[str, tuple] = {}  # folder as given -> its resolved parts
        self._lock = threading.Lock()

    def _parts(self, relative: Union[str, PurePosixPath, Path]) -> List[str]:
        """The parts of a destination; raises if it is not below the output folder."""
        text = str(relative).replace("\\", "/")
        folder, _, name = text.rpartition("/")
        if name and name not in (".", "..") and not text.startswith("/"):
            # The folder is resolved once and kept: a run copies many files
            # into few folders. The name itself is only followed if it is a link.
            folder_parts = self._folder_parts(folder)
            if folder_parts is not None and not os.path.islink(self.root.joinpath(*folder_parts, name)):
                return [*folder_parts, name]
        resolved = _resolved_below(self._resolved_root, text)
        return list(resolved.relative_to(self._resolved_root).parts)

    def _folder_parts(self, folder: str) -> Optional[List[str]]:
        """The resolved parts of a folder below the root; None for a folder that needs the full check."""
        if not folder:
            return []
        parts = self._folder_cache.get(folder)
        if parts is None:
            resolved = (self._resolved_root / folder).resolve()
            if resolved == self._resolved_root:
                parts = ()
            elif self._resolved_root in resolved.parents:
                parts = resolved.relative_to(self._resolved_root).parts
            else:
                raise OutputPathError("the copy would be written outside the output folder")
            if len(self._folder_cache) >= self._MAX_FOLDER_CACHE:
                self._folder_cache.clear()
            self._folder_cache[folder] = parts
        return list(parts)

    def _matches_own(self, parts: List[str]) -> bool:
        if not self._own:
            return False
        key = _key("/".join(parts))
        return any(fnmatch.fnmatchcase(key, pattern) for pattern in self._own)

    def _is_own(self, parts: List[str]) -> bool:
        return any(self._matches_own(parts[:count]) for count in range(1, len(parts) + 1))

    def _taken(self, parts: List[str]) -> bool:
        """True if a source has this name, as its file or as a folder of its file."""
        key = _key("/".join(parts))
        return key in self._used or key in self._folders

    def _file_above(self, parts: List[str]) -> Optional[str]:
        """The source whose file is where a folder of this destination would be."""
        for count in range(1, len(parts)):
            source = self._used.get(_key("/".join(parts[:count])))
            if source is not None:
                return source
        return None

    def _reserve(self, parts: List[str], source: str) -> None:
        self._used[_key("/".join(parts))] = source
        self._reserve_folders(parts, len(parts) - 1)

    def _reserve_folders(self, parts: List[str], count_of_folders: int) -> None:
        for count in range(1, count_of_folders + 1):
            folder = _key("/".join(parts[:count]))
            self._folders[folder] = self._folders.get(folder, 0) + 1

    def is_own(self, relative: Union[str, PurePosixPath, Path]) -> bool:
        """True if the tool writes this path itself, or the path lies below such a folder."""
        return self._is_own(self._parts(relative))

    def claim(self, relative: Union[str, PurePosixPath, Path], source: str = "") -> Path:
        """
        Reserve ``relative`` for ``source`` and return the path to write to
        (below ``root`` as it was given).

        Raises:
            OutputPathError: the path leaves the output folder, is a name of
                the tool itself, or another source of this run already has it.
        """
        parts = self._parts(relative)
        if self._is_own(parts):
            raise OutputPathError(f"the output name {str(relative)!r} is used by the application itself")
        key = _key("/".join(parts))
        with self._lock:
            other = self._used.get(key)
            if other is None:
                other = self._file_above(parts)
            if other is not None:
                raise OutputPathError(
                    f"the output name {str(relative)!r} is already used by the copy of {other}"
                )
            if key in self._folders:
                raise OutputPathError(
                    f"the output name {str(relative)!r} is already used as a folder"
                )
            self._reserve(parts, source)
        return self.root.joinpath(*parts)

    def unique(
        self,
        relative: Union[str, PurePosixPath, Path],
        source: str = "",
        *,
        on_disk: bool = False,
    ) -> Path:
        """
        Reserve ``relative``, or the first free form of it, for ``source``.

        - A part of the path that is a name of the tool itself gets ``_`` in
          front (``manifest.json`` becomes ``_manifest.json``, a folder
          ``thumbnails`` becomes ``_thumbnails``).
        - If another source of this run has the name, ``name.ext`` becomes
          ``name_2.ext``, ``name_3.ext`` and so on. With ``on_disk`` a name
          that exists in the folder is not free either (for folders that
          keep the files of earlier runs).

        Raises:
            OutputPathError: the path leaves the output folder, a folder of
                the path is the file of another source, or no free name was
                found.
        """
        return self._unique(relative, source, on_disk, as_folder=False)

    def unique_folder(
        self,
        relative: Union[str, PurePosixPath, Path],
        source: str = "",
        *,
        on_disk: bool = False,
    ) -> Path:
        """
        Reserve a folder for the files of one source (a database with its
        journal files, a folder of the evidence that is copied as a whole).

        As ``unique``, but the name stands for a folder: a second source
        that would get the same folder gets a numbered one (``name_2``), so
        that the files of two sources are never mixed in one folder. Files
        below the folder are reserved with ``unique`` or ``claim``, or with
        an ``OutputNames`` of the folder.

        Reserve folders side by side, not one inside the folder of another
        source: a folder below a reserved folder is not refused. ``release``
        does not give a folder free again.
        """
        return self._unique(relative, source, on_disk, as_folder=True)

    def _unique(
        self,
        relative: Union[str, PurePosixPath, Path],
        source: str,
        on_disk: bool,
        as_folder: bool,
    ) -> Path:
        parts = self._parts(relative)
        for count in range(1, len(parts) + 1):
            steps = 0
            while self._matches_own(parts[:count]):
                steps += 1
                if steps > self._MAX_OWN_STEPS:
                    raise OutputPathError(f"no free output name for {str(relative)!r}")
                parts[count - 1] = "_" + parts[count - 1]

        name = parts[-1]
        with self._lock:
            other = self._file_above(parts)
            if other is not None:
                raise OutputPathError(
                    f"a folder of the output name {str(relative)!r} is the copy of {other}"
                )
            # The numbers below the last one given for this name are taken:
            # many sources with one name do not search them again each time
            base_key = _key("/".join(parts))
            first = self._next_number.get(base_key, 1)
            for number in range(first, self._MAX_NUMBER + 1):
                if number > 1:
                    parts[-1] = _numbered(name, number)
                if self._taken(parts) or self._matches_own(parts):
                    continue
                dest_path = self.root.joinpath(*parts)
                if on_disk and dest_path.exists():
                    continue
                if as_folder:
                    # Counted as a folder that holds files: no source gets
                    # it as its file, and no other source as its folder
                    self._reserve_folders(parts, len(parts))
                else:
                    self._reserve(parts, source)
                self._next_number[base_key] = number + 1
                return dest_path
        raise OutputPathError(f"no free output name for {str(relative)!r}")

    def release(self, dest_path: Union[str, Path]) -> None:
        """Give a destination this object returned free again (nothing was left there)."""
        try:
            relative = Path(dest_path).relative_to(self.root)
        except ValueError:
            relative = Path(dest_path)
        try:
            parts = self._parts(relative)
        except OutputPathError:
            return
        with self._lock:
            if self._used.pop(_key("/".join(parts)), None) is None:
                return
            # A released name may lie below the numbers given: search from 1 again
            self._next_number.clear()
            for count in range(1, len(parts)):
                folder = _key("/".join(parts[:count]))
                left = self._folders.get(folder, 0) - 1
                if left > 0:
                    self._folders[folder] = left
                else:
                    self._folders.pop(folder, None)

    def sources(self) -> List[str]:
        """The sources that have a destination, in the order they got it."""
        with self._lock:
            return list(self._used.values())


_EXTENSION = re.compile(r"^(.+)(\.[A-Za-z0-9]{1,10})$", re.DOTALL)


def _numbered(name: str, number: int) -> str:
    """
    ``name.ext`` with a number before its extension: ``name_2.ext``.

    An extension is a last dot followed by up to ten letters or digits.
    Any other name gets the number at its end (``Cookies_2``,
    ``Favicons.db-wal_2``, ``.hidden_2``, a flattened path with a dot
    somewhere in it).
    """
    match = _EXTENSION.match(name)
    if match is None:
        return f"{name}_{number}"
    return f"{match.group(1)}_{number}{match.group(2)}"
