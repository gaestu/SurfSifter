"""Paths of the files that an extraction wrote into the case folder (#174).

An extractor copies files into its output folder
(``<case>/evidences/<evidence folder>/<output folder>/``) and names them in
``manifest.json``; the ingestion reads them from there. The case folder can be
moved, renamed, copied or opened on another workstation, so a stored path
never holds the case folder:

- **In a manifest** a path is relative to the output folder of the extractor
  (``stored_path``), with ``/`` between its parts.
- **In the inventory** (``browser_cache_inventory.extracted_path``) a path is
  relative to the evidence folder (``inventory_path``), so it also names the
  output folder: an inventory row does not say which extractor wrote it.
- **Reading** (``resolve_stored_path``): a stored path is resolved against
  the folder the ingestion runs in. An absolute path written by an earlier
  version is mapped to that folder as well, by its part below the folder (or
  by its file name, if that cannot be told), so an ingestion never reads a
  file outside the folder it was given.

A file that a manifest names and that is not there is an error of the run
(``missing_files``); the ingestion stops before it changes the database.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, List, Optional, Sequence, Union

from core.output_paths import OutputPathError

__all__ = [
    "MissingFile",
    "extracted_file_location",
    "inventory_path",
    "missing_files",
    "resolve_stored_path",
    "stored_path",
]

PathLike = Union[str, Path]

# A path of either form: "/" and "\" separate parts. Names that an extractor
# writes never hold a "\" (core.output_paths.safe_name replaces it).
_SEPARATORS = re.compile(r"[/\\]")
# An absolute path of Windows: a drive ("C:\", "C:/") or a share ("\\server")
_WINDOWS_ABSOLUTE = re.compile(r"^(?:[A-Za-z]:[/\\]|[/\\]{2})")


def stored_path(path: PathLike, output_dir: PathLike) -> str:
    """
    The form of ``path`` that a manifest holds: relative to ``output_dir``.

    Raises:
        OutputPathError: ``path`` is not below ``output_dir``.
    """
    try:
        relative = Path(path).relative_to(Path(output_dir))
    except ValueError:
        raise OutputPathError(f"{path} is not below the output folder {output_dir}") from None
    if not relative.parts or ".." in relative.parts:
        raise OutputPathError(f"{path} is not below the output folder {output_dir}")
    return relative.as_posix()


def inventory_path(path: PathLike, output_dir: PathLike) -> str:
    """
    The form of ``path`` that the inventory holds: relative to the evidence
    folder, the folder that holds ``output_dir``.

    Raises:
        OutputPathError: ``path`` is not below ``output_dir``.
    """
    stored_path(path, output_dir)
    return stored_path(path, Path(output_dir).parent)


def _parts(text: str) -> List[str]:
    return [part for part in _SEPARATORS.split(text) if part and part != "."]


def _is_absolute(text: str) -> bool:
    return text.startswith(("/", "\\")) or bool(_WINDOWS_ABSOLUTE.match(text))


# A part that names a drive ("C:", "C:name"): joined on Windows it replaces the base
_DRIVE_PART = re.compile(r"^[A-Za-z]:")


def _usable(parts: Sequence[str]) -> bool:
    return not any(part == ".." or _DRIVE_PART.match(part) for part in parts)


def _below(parts: Sequence[str], base: Path) -> Optional[List[str]]:
    """
    The part of an absolute ``parts`` below the longest tail of ``base`` it
    holds; an empty list if it ends there (the path names the folder itself).
    """
    base_parts = _parts(str(base))
    for length in range(len(base_parts), 0, -1):
        tail = base_parts[-length:]
        for start in range(0, len(parts) - length + 1):
            if list(parts[start:start + length]) == tail:
                rest = list(parts[start + length:])
                if _usable(rest):
                    return rest
    return None


def _inside(path: Path, base: Path, text: str) -> Path:
    """``path`` if it is ``base`` or lies below it (compared as text, links not followed)."""
    if path != base and base not in path.parents:
        raise OutputPathError(f"the stored path {text!r} leads out of {base}")
    return path


def resolve_stored_path(stored: PathLike, base: PathLike) -> Path:
    """
    Where the file of a stored path is, below ``base``.

    ``base`` is the folder the path was stored relative to: the output folder
    of the extractor for a manifest, the evidence folder for the inventory.

    - A relative path is joined to ``base``.
    - An absolute path (written by an earlier version, also on Windows) is
      mapped to ``base`` by its part below the longest end of ``base`` that
      it holds (``.../evidences/<evidence>/<output folder>/<rest>`` becomes
      ``base/<rest>``; a path that ends there names ``base`` itself). If it
      holds no part of ``base``, the file name is taken: ``base/<name>``.

    The result is ``base`` or lies below it, compared as text: a part that
    names a drive (``C:x``) is refused like ``..``. Links below ``base`` are
    not followed here; code that opens a file where a link could lead out
    checks that with ``core.output_paths.contained_path``.

    Raises:
        OutputPathError: the path is empty, has a ``..`` or drive part, or
            would lead out of ``base``.
    """
    base = Path(base)
    text = str(stored)
    parts = _parts(text)
    if not parts:
        raise OutputPathError(f"the stored path {text!r} is empty")
    if not _is_absolute(text):
        if not _usable(parts):
            raise OutputPathError(f"the stored path {text!r} leads out of {base}")
        return _inside(base.joinpath(*parts), base, text)
    rest = _below(parts, base)
    if rest is not None:
        return _inside(base.joinpath(*rest), base, text)
    if not _usable(parts[-1:]) or parts[-1].endswith(":"):
        raise OutputPathError(f"the stored path {text!r} names no file")
    return _inside(base / parts[-1], base, text)


@dataclass(frozen=True)
class MissingFile:
    """A file that a manifest names and that is not in the output folder."""

    stored: str
    # Where it was looked for; None if the stored path is not usable
    looked_at: Optional[Path]
    reason: str

    def message(self) -> str:
        return f"Extracted file not found: {self.stored}"

    def details(self) -> str:
        where = f"looked for it at {self.looked_at}" if self.looked_at else self.reason
        return f"{where}; nothing of this run was ingested or deleted"


def missing_files(stored_paths: Iterable[Optional[PathLike]], base: PathLike) -> List[MissingFile]:
    """
    The stored paths that do not lead to an existing file or folder below ``base``.

    Empty values (``None``, ``""``: a copy that failed and was recorded as
    such) are left out. Each path is reported once, in the order given.
    """
    missing: List[MissingFile] = []
    seen = set()
    for stored in stored_paths:
        if stored is None or stored == "":
            continue
        text = str(stored)
        if text in seen:
            continue
        seen.add(text)
        try:
            path = resolve_stored_path(text, base)
        except OutputPathError as exc:
            missing.append(MissingFile(text, None, str(exc)))
            continue
        if not path.exists():
            missing.append(MissingFile(text, path, "not found"))
    return missing


def extracted_file_location(evidence_dir: Path, stored: str, run_id: Optional[str] = None) -> Path:
    """
    Where the extracted file of an inventory row is (#174).

    The inventory holds the path relative to the evidence folder
    (``<case>/evidences/<evidence folder>``); it is resolved as an ingestion
    resolves a manifest path, so an absolute path of an earlier version is
    mapped into this case folder. A row of an earlier version can also hold a
    path relative to the output folder of its extractor: then the output
    folders of the evidence are tried, and their folders named after the
    run id of the row (Firefox Cache stored only the file name of a copy
    in ``<output folder>/<run id>/``); a file found in exactly one place
    is taken. Returns the path to show in a "not found" message if the
    file is nowhere.

    Raises:
        OutputPathError: the stored path leads out of the evidence folder.
    """
    path = resolve_stored_path(stored, evidence_dir)
    if path.exists() or not evidence_dir.is_dir():
        return path
    found = []
    for folder in sorted(evidence_dir.iterdir()):
        if not folder.is_dir():
            continue
        bases = [folder]
        if run_id and _usable([run_id]) and len(_parts(run_id)) == 1 and _parts(run_id)[0] == run_id:
            bases.append(folder / run_id)
        for base in bases:
            try:
                candidate = resolve_stored_path(stored, base)
            except OutputPathError:
                continue
            if candidate.exists():
                found.append(candidate)
    return found[0] if len(found) == 1 else path
