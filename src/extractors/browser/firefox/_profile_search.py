"""
The profile folders the Firefox extractors search (#6).

Firefox keeps its profiles below the profile roots of ``_patterns.py``. A
profile can also lie in any other folder: ``profiles.ini`` names it. The
extractors read the ``profiles.ini`` files of the evidence before their search
and search those folders too::

    profiles = find_profiles(evidence_fs, evidence_conn, evidence_id, browsers,
                             callbacks, manifest_data)
    result = discover_from_file_list(
        ...,
        path_patterns=profiles.like_patterns(),
        path_patterns_are_like=True,
        match_check=profiles.check,
    )
    browser = profiles.browser_of(match.file_path, match.partition_index)

Every extractor reads the files itself, so that its result does not depend on
whether another extractor has run. Without a profile in another folder the
patterns, the check and the labels are those of ``_patterns.py`` alone.

A folder of ``profiles.ini`` is only searched when the file list has files of
a Firefox profile in it, and then only in the places Firefox writes to
(``PROFILE_SUBFOLDERS``): a profile can lie in a folder with other files, and
the text of ``profiles.ini`` comes from the evidence.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from core.database.helpers.firefox_profiles import PROFILE_SUBFOLDERS
from core.logging import get_logger

from ..._shared.file_list_discovery import (
    FileListMatch,
    PartitionUnavailable,
    discover_from_file_list,
    open_listed_partition,
    record_discovery_notes,
)
from ..._shared.listed_file_read import ListedRead, open_listed_file
from ..._shared.log_text import EVIDENCE_TEXT_LIMIT, log_safe
from ._patterns import (
    FIREFOX_ARTIFACTS,
    detect_browser_from_path,
    escape_like,
    extract_profile_from_path,
    get_artifact_like_patterns,
    get_profile_root_like_patterns,
    profile_root_check,
    root_tail,
    root_to_like,
)
from ._profiles_ini import MAX_INI_BYTES, IniFile, parse_ini

LOGGER = get_logger("extractors.browser.firefox.profile_search")

PROFILES_INI = "profiles.ini"

# Files that show that a folder is a Firefox profile. times.json is written
# when a profile is created, before its first start.
PROFILE_MARKERS = (
    "prefs.js",
    "places.sqlite",
    "cookies.sqlite",
    "compatibility.ini",
    "times.json",
    "permissions.sqlite",
    "formhistory.sqlite",
    "favicons.sqlite",
    "key4.db",
    "cert9.db",
    "containers.json",
    "sessionstore.jsonlz4",
)

# Where the folder of a profile is (``ProfileFolder.state``)
STATE_DEFAULT = "default"          # below the profile roots of the browsers
STATE_CUSTOM = "custom"            # in another folder, which is searched too
STATE_DELETED = "deleted"          # the file list has deleted files of it only
STATE_NOT_FOUND = "not_found"      # no file of a profile in that folder
STATE_UNRESOLVED = "unresolved"    # the text names no folder of the evidence

# SQLite rejects a LIKE pattern above 50,000 bytes; no real path comes near
_MAX_FOLDER_LENGTH = 4096
_MAX_FOLDER_DEPTH = 128
# Not more than this many places are looked up for one profiles.ini: the text
# of the file and the folders it names come from the evidence. A file with more
# is reported like one that could not be read
MAX_PLACES_PER_INI = 1000
# And not more than about this many for all of them: once it is reached, no
# further profiles.ini is looked up, which is reported too
MAX_PLACES = 10_000
# With more folders than this outside the profile roots the file list is
# searched without them, by the file names alone: ``check`` finds the files
_MAX_FOLDER_PATTERNS = 100
# Not more than this many lines about profiles in the run log
_MAX_LOGGED_PROFILES = 50
_MAX_LOGGED_COPIES = 5

# Why a profile that a profiles.ini names is not searched
NOT_SEARCHED_TEXTS = {
    STATE_DELETED: "the file list has only deleted files of this profile",
    STATE_NOT_FOUND: "the file list has no profile in this folder",
    STATE_UNRESOLVED: "the folder cannot be looked up in the evidence",
}
_DRIVE = re.compile(r"^[A-Za-z]:[\\/]")


@dataclass(frozen=True)
class ProfileFolder:
    """
    A place in the evidence that a profile section of ``profiles.ini`` names.

    Attributes:
        ini_path: File list path of the ``profiles.ini``
        ini_partition: Partition of the ``profiles.ini``
        section: The section (``Profile0``)
        browser: The browser of the ``profiles.ini``
        state: One of the ``STATE_`` values
        folder: The profile folder as the file list has it, without a ``/`` in
            front; None if there is none
        partition: The partition of ``folder``
        note: What there is to say about how it was found, or why not
        path_written: The path as ``profiles.ini`` has it, shortened if long
    """

    ini_path: str
    ini_partition: int
    section: str
    browser: str
    state: str
    folder: Optional[str] = None
    partition: Optional[int] = None
    note: Optional[str] = None
    path_written: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """For the manifest."""
        return {
            "profiles_ini": self.ini_path,
            "profiles_ini_partition": self.ini_partition,
            "section": self.section,
            "path": self.path_written,
            "browser": self.browser,
            "state": self.state,
            "folder": self.folder,
            "partition_index": self.partition,
            "note": self.note,
        }


@dataclass
class ProfileSearch:
    """
    The folders one run searches: the profile roots of ``browsers`` and the
    folders ``profiles.ini`` files name outside of them.

    Attributes:
        browsers: Browser keys, as for ``get_profile_root_like_patterns``
        folders: Every profile that a ``profiles.ini`` names
        notes: ``profiles.ini`` files that could not be read, or not completely
        copies: ``profiles.ini`` files inside a profile, which are not read
    """

    browsers: Sequence[str]
    folders: List[ProfileFolder] = field(default_factory=list)
    notes: List[str] = field(default_factory=list)
    copies: List[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.browsers = list(self.browsers)
        self._below_root = profile_root_check(self.browsers)
        # The profiles outside the profile roots, by partition and folder. The
        # first profiles.ini that names a folder gives the browser. A deleted
        # one is kept for its label (Firefox Cache reads deleted files), its
        # folder is not searched.
        self._custom: Dict[Tuple[int, str], ProfileFolder] = {}
        for item in self.folders:
            if item.state not in (STATE_CUSTOM, STATE_DELETED) or not item.folder or item.partition is None:
                continue
            if not self._below_root(f"{item.folder}/x"):
                self._custom.setdefault((item.partition, item.folder), item)

    @property
    def custom_folders(self) -> List[ProfileFolder]:
        """The profiles outside the profile roots whose files the file list has."""
        return [item for item in self.folders if item.state == STATE_CUSTOM]

    @property
    def not_searched(self) -> List[ProfileFolder]:
        """The profiles a ``profiles.ini`` names outside the profile roots
        whose folder is deleted, not in the file list or cannot be looked up."""
        return [
            item for item in self.folders
            if item.state in (STATE_DELETED, STATE_NOT_FOUND, STATE_UNRESOLVED)
            and not (item.folder and self._below_root(f"{item.folder}/x"))
        ]

    def like_patterns(self) -> List[str]:
        """
        ``LIKE`` patterns for every file below the searched folders. They find
        more than that; pass ``check`` as ``match_check`` with them. Empty if
        no browser of the family is searched (then do not query at all: no
        path pattern means no path filter).
        """
        patterns = get_profile_root_like_patterns(self.browsers)
        if patterns:
            folders = self._custom_names()
            if len(folders) > _MAX_FOLDER_PATTERNS:
                return ["%"]
            patterns.extend(f"%{escape_like(folder)}/%" for folder in folders)
        return patterns

    def artifact_like_patterns(self, artifact: str) -> List[str]:
        """``LIKE`` patterns for the paths of one entry of ``FIREFOX_ARTIFACTS``
        below the searched folders; see ``like_patterns``."""
        patterns = get_artifact_like_patterns(self.browsers, artifact)
        if patterns:
            # "*/webappsstore.sqlite": the "*" stands for the profile folder
            below_profile = dict.fromkeys(root_tail(path) for path in FIREFOX_ARTIFACTS[artifact])
            folders = self._custom_names()
            if len(folders) > _MAX_FOLDER_PATTERNS:
                return [f"%{root_to_like(path)}" for path in below_profile]
            patterns.extend(
                f"%{escape_like(folder)}/{root_to_like(path)}"
                for folder in folders
                for path in below_profile
            )
        return patterns

    def check(self, match: FileListMatch) -> bool:
        """Tell whether a file list row lies in one of the searched folders."""
        if self._below_root(match.file_path):
            return True
        profile = self._custom_profile(match.file_path, match.partition_index)
        return profile is not None and profile.state == STATE_CUSTOM

    def browser_of(self, path: str, partition: Optional[int]) -> str:
        """The browser of a file; of a profile outside the profile roots, the
        browser of the ``profiles.ini`` that names it."""
        labels = self.custom_labels(path, partition)
        return labels[0] if labels else detect_browser_from_path(path)

    def profile_of(self, path: str, partition: Optional[int]) -> str:
        """The profile of a file; of a profile outside the profile roots, the
        name of its folder."""
        labels = self.custom_labels(path, partition)
        return labels[1] if labels else extract_profile_from_path(path)

    def custom_labels(self, path: str, partition: Optional[int]) -> Optional[Tuple[str, str]]:
        """(browser, profile) of a file in a profile outside the profile
        roots, None for every other file."""
        if not self._custom or self._below_root(path):
            return None
        profile = self._custom_profile(path, partition)
        if profile is None:
            return None
        return profile.browser, profile.folder.rsplit("/", 1)[-1]

    def _custom_names(self) -> List[str]:
        return list(dict.fromkeys(
            folder for (_, folder), item in self._custom.items() if item.state == STATE_CUSTOM
        ))

    def _custom_profile(self, path: str, partition: Optional[int]) -> Optional[ProfileFolder]:
        """The profile outside the profile roots that a path lies in, the
        innermost one."""
        if not self._custom:
            return None
        path = path.lstrip("/")
        # No profile of ``_custom`` lies deeper than _MAX_FOLDER_DEPTH folders
        parts = path.split("/", _MAX_FOLDER_DEPTH)
        end = len(path) - len(parts[-1]) - 1
        while end > 0:
            profile = self._custom.get((partition, path[:end]))
            if profile is not None:
                inside, below, _ = path[end + 1:].partition("/")
                if not below or inside.lower() in PROFILE_SUBFOLDERS:
                    return profile
            end = path.rfind("/", 0, end)
        return None


@dataclass(frozen=True)
class ProfilesIni:
    """A ``profiles.ini`` of the evidence and its content."""

    path: str
    partition: int
    browser: str
    content: IniFile


def find_ini_files(
    evidence_conn, evidence_id: int, browsers: Iterable[str], names: Sequence[str],
) -> Tuple[List[FileListMatch], List[FileListMatch]]:
    """
    Find the ``profiles.ini`` or ``installs.ini`` files (``names``) of the
    searched browsers: the files the browser reads, and the copies.

    A file belongs to a browser if it lies below a profile root (Linux: in
    the root itself; LibreWolf, Tor Browser and Android also in a folder below
    a root) or beside the folder ``Profiles`` that is one (Windows, macOS).
    Other programs of Mozilla have files with these names too (Thunderbird,
    SeaMonkey). A file inside a profile below a root is a copy.

    Raises:
        FileListQueryError: If a file list query fails
    """
    below_root = profile_root_check(browsers)

    def of_browser(path: str) -> bool:
        return below_root(path) or below_root(f"{path.rpartition('/')[0]}/Profiles/x")

    found = discover_from_file_list(
        evidence_conn, evidence_id, filename_patterns=list(names), path_check=of_browser,
    ).get_all_matches()
    # The usual place is the root itself: then no second query is made
    if not any(below_root(match.file_path.rpartition("/")[0]) for match in found):
        return found, []
    # The profiles below a root. A root can have files of a profile itself
    # (Android) and still hold the folder with the profiles.ini
    profiles = {
        (partition, folder)
        for partition, folder in _listed_profile_folders(evidence_conn, evidence_id).live
        if folder.count("/") < _MAX_FOLDER_DEPTH and below_root(folder)
    }

    def in_profile(match: FileListMatch) -> bool:
        # From the top: a profile deeper than _MAX_FOLDER_DEPTH does not count
        folders = match.file_path.strip("/").split("/", _MAX_FOLDER_DEPTH)[:-1]
        return any(
            (match.partition_index, "/".join(folders[:count])) in profiles for count in range(1, len(folders) + 1)
        )

    files: List[FileListMatch] = []
    copies: List[FileListMatch] = []
    for match in found:
        (copies if in_profile(match) else files).append(match)
    return files, copies


def browser_of_ini(path: str, profile: str = "x") -> str:
    """The browser of a ``profiles.ini``, for a profile folder named
    ``profile`` (its name can tell Firefox ESR and Developer Edition)."""
    folder = path.rpartition("/")[0]
    return detect_browser_from_path(f"{folder}/Profiles/{profile}/prefs.js")


def load_profiles(evidence_fs, evidence_conn, evidence_id: int, browsers: Iterable[str]) -> ProfileSearch:
    """
    Read the ``profiles.ini`` files of the evidence and give the folders to
    search. A file that could not be read is in the ``notes`` of the result.

    Raises:
        FileListQueryError: If a file list query fails
    """
    browsers = list(browsers)
    notes: List[str] = []
    copies: List[str] = []
    ini_files = read_profiles_ini_files(evidence_fs, evidence_conn, evidence_id, browsers, notes, copies)
    folders = resolve_profiles(evidence_conn, evidence_id, browsers, ini_files, notes, only_outside_roots=True)
    return ProfileSearch(browsers, folders, notes, copies)


def find_profiles(
    evidence_fs,
    evidence_conn,
    evidence_id: int,
    browsers: Iterable[str],
    callbacks,
    manifest_data: Dict[str, Any],
) -> ProfileSearch:
    """
    The folders to search in a run (``load_profiles``), recorded for the run.

    The manifest gets the profiles outside the profile roots
    (``custom_profiles``), and a note for each ``profiles.ini`` that could not
    be read: files of a profile may then be missing, so the run is ``partial``.

    Without a connection the profile roots alone are given; the search that
    follows ends with the error for a missing file list.

    Raises:
        FileListQueryError: If a file list query fails
    """
    if evidence_conn is None:
        return ProfileSearch(list(browsers))
    search = load_profiles(evidence_fs, evidence_conn, evidence_id, browsers)
    record_unread_notes(manifest_data, callbacks, search.notes)
    record_custom_profiles(manifest_data, callbacks, search)
    return search


def record_unread_notes(manifest_data: Dict[str, Any], callbacks, notes: Iterable[str]) -> None:
    """Record the ``profiles.ini`` files that could not be read, or not
    completely: the run is ``partial``."""
    record_discovery_notes(manifest_data, callbacks, [
        f"{note}. A profile it places outside the default folders is not searched." for note in notes
    ])


def record_custom_profiles(manifest_data: Dict[str, Any], callbacks, search: ProfileSearch) -> None:
    """Write the profiles outside the profile roots into the manifest and the
    run log: those that are searched, which is the reason for their files, and
    those that are not, whose files are missing in the result. The copies of
    ``profiles.ini`` that were not read are named in the run log."""
    if search.copies:
        callbacks.on_log(log_safe(
            f"{len(search.copies):d} profiles.ini inside a folder with files of a profile taken for a copy and not read: "
            + ", ".join(search.copies[:_MAX_LOGGED_COPIES]), EVIDENCE_TEXT_LIMIT,
        ), "info")
    custom, missing = search.custom_folders, search.not_searched
    if not custom and not missing:
        return
    manifest_data["custom_profiles"] = [item.to_dict() for item in custom + missing]
    lines = [
        (f"Profile outside the default folders, named by {item.ini_path} (partition {item.ini_partition}): "
         f"partition {item.partition}, {item.folder}" + (f" ({item.note})" if item.note else ""), "info")
        for item in custom
    ] + [
        (f"Profile not searched, named by {item.ini_path} (partition {item.ini_partition}), {item.section}, "
         f"path {item.path_written}: {item.note or NOT_SEARCHED_TEXTS[item.state]}", "warning")
        for item in missing
    ]
    for text, level in lines[:_MAX_LOGGED_PROFILES]:
        callbacks.on_log(log_safe(text, EVIDENCE_TEXT_LIMIT), level)
    if len(lines) > _MAX_LOGGED_PROFILES:
        callbacks.on_log(
            f"{len(lines) - _MAX_LOGGED_PROFILES:d} more profiles outside the default folders: "
            "see custom_profiles in manifest.json", "warning",
        )


def read_profiles_ini_files(
    evidence_fs,
    evidence_conn,
    evidence_id: int,
    browsers: Sequence[str],
    notes: List[str],
    copies: List[str],
) -> List[ProfilesIni]:
    """
    Read every ``profiles.ini`` of the searched browsers, on all partitions.

    A file that cannot be read is left out, with a text in ``notes``; a copy
    inside a profile (``find_ini_files``) is left out and named in ``copies``.

    Raises:
        FileListQueryError: If the file list query fails
    """
    found, inside = find_ini_files(evidence_conn, evidence_id, browsers, [PROFILES_INI])
    copies.extend(f"{match.file_path} (partition {match.partition_index})" for match in inside)
    by_partition: Dict[int, List[FileListMatch]] = {}
    for match in found:
        by_partition.setdefault(match.partition_index, []).append(match)
    files: List[ProfilesIni] = []
    for partition in sorted(by_partition):
        matches = sorted(by_partition[partition], key=lambda match: match.file_path)
        try:
            with open_listed_partition(evidence_fs, partition) as partition_fs:
                for match in matches:
                    try:
                        content = read_small_file(partition_fs, match.file_path, match).content
                    except Exception as exc:
                        LOGGER.warning("Reading a profiles.ini failed: %s", exc)
                        notes.append(_unread_note(match.file_path, partition, str(exc)))
                        continue
                    files.append(ProfilesIni(
                        match.file_path, partition, browser_of_ini(match.file_path), parse_ini(content),
                    ))
        except PartitionUnavailable as exc:
            notes.extend(_unread_note(match.file_path, partition, exc.reason) for match in matches)
    return files


def _unread_note(path: str, partition: int, reason: str) -> str:
    return f"{path} (partition {partition}) could not be read: {reason}"


def read_small_file(fs, path: str, row: Any, limit: int = MAX_INI_BYTES) -> ListedRead:
    """
    Read a file of the file list, at most ``limit`` bytes. ``row`` as for
    ``listed_file_read.open_listed_file``.

    Raises:
        ValueError: If the file is larger
        Whatever the read raises
    """
    listed = open_listed_file(fs, path, row)
    data = bytearray()
    for chunk in listed.chunks:
        data += chunk
        if len(data) > limit:
            raise ValueError(f"the file is larger than {limit:d} bytes")
    return ListedRead(bytes(data), listed.read_by, listed.stored_as)


def profile_sections(ini: IniFile) -> List[Tuple[str, Dict[str, str]]]:
    """The profile sections of a ``profiles.ini`` (``[Profile0]``, …). Firefox
    reads them by number and stops at the first one that is missing; a section
    behind a gap is given here too. A number has at most nine digits: the name
    is repeated at every place the profile is found."""
    return [
        (name, values) for name, values in ini.sections.items() if re.fullmatch(r"Profile[0-9]{1,9}", name)
    ]


def resolve_profiles(
    evidence_conn,
    evidence_id: int,
    browsers: Sequence[str],
    ini_files: Sequence[ProfilesIni],
    notes: List[str],
    *,
    only_outside_roots: bool = False,
) -> List[ProfileFolder]:
    """
    Find the folder of every profile of the ``profiles.ini`` files in the file
    list.

    A profile with a relative path lies on the partition of its
    ``profiles.ini``. An absolute path names a drive or a mount point, not a
    partition: its folder is looked for on every partition, and a profile that
    is found on two gives two entries.

    Args:
        only_outside_roots: Leave out the profiles whose path is relative and
            below a profile root: no query is made when there is no other one
        notes: Gets a text for each ``profiles.ini`` that names more than
            ``MAX_PLACES_PER_INI`` places, and one if all of them name more
            than ``MAX_PLACES``; the rest is left out

    Raises:
        FileListQueryError: If the file list query fails
    """
    below_roots = profile_root_check(browsers)
    wanted: List[Tuple[ProfilesIni, List[Tuple[str, _Target]]]] = []
    for ini in ini_files:
        targets = []
        for section, values in profile_sections(ini.content):
            target = _target_of(ini, values)
            if only_outside_roots and target.relative and target.folder and below_roots(f"{target.folder}/x"):
                continue
            if len(targets) == MAX_PLACES_PER_INI:
                notes.append(_too_many_note(ini))
                break
            targets.append((section, target))
        wanted.append((ini, targets))
    if any(target.folder for _, targets in wanted for _, target in targets):
        listed = _listed_profile_folders(evidence_conn, evidence_id)
    else:
        listed = _ListedFolders()

    found: List[ProfileFolder] = []
    for ini, targets in wanted:
        if len(found) >= MAX_PLACES:
            notes.append(
                f"The profiles.ini files name more than {MAX_PLACES:d} profile folders; those of {ini.path} "
                f"(partition {ini.partition}) and of the files after it were not looked up"
            )
            break
        places: List[ProfileFolder] = []
        too_many = _too_many_note(ini)
        for section, target in targets:
            places.extend(_resolve(ini, section, target, listed, below_roots))
            if len(places) > MAX_PLACES_PER_INI:
                del places[MAX_PLACES_PER_INI:]
                if too_many not in notes:
                    notes.append(too_many)
                break
        found.extend(places)
    return found


def _too_many_note(ini: ProfilesIni) -> str:
    return (
        f"{ini.path} (partition {ini.partition}) names more than {MAX_PLACES_PER_INI:d} profile folders; "
        "the others were not looked up"
    )


@dataclass(frozen=True)
class _Target:
    """
    What the ``Path`` of a profile section names.

    Attributes:
        written: The path as the file has it, shortened if long
        folder: The folder without a ``/`` in front, None if it cannot be
            looked up (``note`` says why)
        relative: The path starts at the folder of the ``profiles.ini``, so
            the folder is on its partition
        any_mount: The folder can be below a mount point: its path on its
            partition may lack folders in front
    """

    written: Optional[str]
    folder: Optional[str] = None
    relative: bool = False
    any_mount: bool = False
    note: Optional[str] = None


def _target_of(ini: ProfilesIni, values: Dict[str, str]) -> _Target:
    """The folder the ``Path`` and ``IsRelative`` of a profile section name."""
    text = values.get("Path")
    written = text[:EVIDENCE_TEXT_LIMIT] if text else None
    if not text:
        return _Target(written, note="the section has no path")
    if "\x00" in text or len(text) > _MAX_FOLDER_LENGTH:
        return _Target(written, note="the path is not valid")
    any_mount = False
    relative = values.get("IsRelative") == "1"
    if relative:
        base = [part for part in ini.path.split("/")[:-1] if part]
        folder = _normalized([*base, *text.replace("\\", "/").split("/")])
        if folder is None:
            return _Target(written, relative=True, note="the path leads out of the volume")
    elif _DRIVE.match(text):
        folder = _normalized(text[2:].replace("\\", "/").split("/"))
    elif text.startswith("\\\\"):
        return _Target(written, note="the path is on a network share")
    elif text.startswith("/"):
        # A partition is mounted anywhere (/home, /mnt/data): below the mount
        # point the path is shorter in the file list of that partition
        folder, any_mount = _normalized(text.split("/")), True
    else:
        # Old versions on macOS wrote an alias record as base64 text
        return _Target(written, note="the path is no readable folder path (an alias of an old macOS version?)")
    if folder is None:
        return _Target(written, note="the path names the top of a volume")
    if folder.count("/") >= _MAX_FOLDER_DEPTH:
        return _Target(written, relative=relative, note="the path has too many folders")
    return _Target(written, folder, relative, any_mount)


def _normalized(parts: Iterable[str]) -> Optional[str]:
    """Join the parts of a path, with ``.`` and ``..`` resolved. None for the
    top of a volume and for a path that leads above it."""
    result: List[str] = []
    for part in parts:
        if part in ("", "."):
            continue
        if part == "..":
            if not result:
                return None
            result.pop()
            continue
        result.append(part)
    return "/".join(result) or None


def _lower(folder: str) -> bytes:
    """A folder with A to Z in lower case, and no other letter changed (much
    faster than ``str.translate`` for a text that is not ASCII)."""
    return folder.encode("utf-8", errors="surrogatepass").lower()


@dataclass
class _ListedFolders:
    """The folders of the file list that hold files of a Firefox profile."""

    # (partition, folder) -> it has files that are not deleted
    live: Dict[Tuple[int, str], bool] = field(default_factory=dict)
    # The folder in lower case (_lower) -> partition -> its spellings there
    spellings: Dict[bytes, Dict[int, Set[str]]] = field(default_factory=dict)
    # The same with the spellings that count, filled by ``_counting``
    _found: Dict[bytes, Dict[int, List[str]]] = field(default_factory=dict)

    def add(self, partition: int, folder: str, live: bool) -> None:
        key = (partition, folder)
        self.live[key] = self.live.get(key, False) or live
        self.spellings.setdefault(_lower(folder), {}).setdefault(partition, set()).add(folder)

    def _counting(self, lower: bytes) -> Dict[int, List[str]]:
        """The spellings of a folder by partition: those with files that are
        not deleted, or all if there is none. Made once for each folder of the
        file list; one that is not there is not kept, a profiles.ini can name
        any number of them."""
        if lower not in self.spellings:
            return {}
        found = self._found.get(lower)
        if found is None:
            found = self._found[lower] = {}
            for index, names in sorted(self.spellings[lower].items()):
                here = sorted(names)
                found[index] = [name for name in here if self.live[index, name]] or here
        return found

    def find(self, folder: str, partition: Optional[int]) -> List[Tuple[int, str]]:
        """
        Where a folder is, on one partition or on all: (partition, folder).

        On each partition the exact spelling counts; another one only if the
        exact one is not there (Windows, macOS). A folder with files that are
        not deleted counts before one with deleted files only.
        """
        found: List[Tuple[int, str]] = []
        for index, names in self._counting(_lower(folder)).items():
            if partition is not None and index != partition:
                continue
            # The exact spelling is one of ``names`` if it has files that are
            # not deleted, or if no spelling has
            exact = self.live.get((index, folder))
            if exact or (exact is not None and not self.live[index, names[0]]):
                found.append((index, folder))
            else:
                found.extend((index, name) for name in names)
        return found


def _listed_profile_folders(evidence_conn, evidence_id: int) -> _ListedFolders:
    result = discover_from_file_list(
        evidence_conn, evidence_id, filename_patterns=list(PROFILE_MARKERS), exclude_deleted=False,
    )
    folders = _ListedFolders()
    for match in result.get_all_matches():
        folder = match.file_path.strip("/").rpartition("/")[0]
        # A file at the top of a volume: that is no profile folder
        if folder and len(folder) <= _MAX_FOLDER_LENGTH:
            folders.add(match.partition_index, folder, not match.deleted)
    return folders


def _resolve(
    ini: ProfilesIni,
    section: str,
    target: _Target,
    listed: _ListedFolders,
    below_roots,
) -> List[ProfileFolder]:
    """
    The places of one profile; one entry without a partition if there is none.

    Every place with files that are not deleted is taken, also below different
    mount points: an old copy on one partition must not hide the profile on
    another. Deleted places are given only if there is no other one.
    """
    def entry(state: str, folder: Optional[str], partition: Optional[int], note: Optional[str]) -> ProfileFolder:
        name = (folder or target.folder or "x").rsplit("/", 1)[-1]
        return ProfileFolder(
            ini.path, ini.partition, section, browser_of_ini(ini.path, name),
            state, folder, partition, note, target.written,
        )

    if target.folder is None:
        return [entry(STATE_UNRESOLVED, None, None, target.note)]

    live: List[ProfileFolder] = []
    deleted: List[ProfileFolder] = []
    folder = target.folder
    note = None
    while folder:
        for partition, name in listed.find(folder, ini.partition if target.relative else None):
            if not listed.live[partition, name]:
                deleted.append(entry(STATE_DELETED, name, partition, note))
            else:
                state = STATE_DEFAULT if below_roots(f"{name}/x") else STATE_CUSTOM
                live.append(entry(state, name, partition, note))
        folder = folder.partition("/")[2] if target.any_mount else ""
        note = f"found as {folder}, without the folders in front of it"
    if live or deleted:
        return live or deleted
    return [entry(STATE_NOT_FOUND, target.folder if target.relative else None,
                  ini.partition if target.relative else None, None)]
