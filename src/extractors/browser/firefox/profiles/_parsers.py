"""
Parsers for the four files of the Firefox Profiles extractor (#6, #4).

They take the bytes of a file and give plain values; nothing here knows the
evidence or the database. What a file has that is not known is given back in
``problems``, for the extraction warnings. What of it cannot be read is
counted in an ``UnreadParts`` too (#233); without one the first such thing
raises ``PartNotRead``.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from core.database.helpers.firefox_profiles import user_context_id_or_none
from extractors._shared.unread_json import json_type
from extractors._shared.unread_parts import PartNotRead, UnreadParts, row_not_read, value_not_read

from .._profile_search import profile_sections
from .._profiles_ini import IniFile, parse_ini

# Kinds of ``Problem``
UNKNOWN_KEY = "unknown_key"
IGNORED_LINES = "ignored_lines"
WRONG_TYPE = "wrong_type"
SHORTENED = "shortened"

# Not more than this many problems of one file are given
MAX_PROBLEMS = 50
# Names of sites written into one problem; the copied file has all of them
MAX_SITES_NAMED = 100
# These values of an INI file go into the rows of several profiles or
# installations. Real ones are short; a longer one is cut and reported, or a
# file of 1 MB could fill the disk. The copied file has all of it
MAX_VALUE_LENGTH = 1000

_MAX_INTEGER = 2**63 - 1


@dataclass(frozen=True)
class Problem:
    """Something in a file that is not as known."""

    kind: str
    item: str
    detail: str = ""


def _limited(problems: Iterable[Problem]) -> List[Problem]:
    """Each problem once, at most ``MAX_PROBLEMS`` and one that says how many
    more there are, the unknown keys last."""
    found = sorted(dict.fromkeys(problems), key=lambda problem: problem.kind == UNKNOWN_KEY)
    more = len(found) - MAX_PROBLEMS
    if more <= 0:
        return found
    return [*found[:MAX_PROBLEMS], Problem(found[MAX_PROBLEMS].kind, "more", f"{more:d} more are not listed")]


def _empty_sections(ini: IniFile) -> List[Problem]:
    """The sections without a key, which give no row."""
    return [
        Problem(UNKNOWN_KEY, f"[{name}]", "section without a key") for name in sorted(ini.headers - set(ini.sections))
    ]


def _read_ini(content: bytes, unread: Optional[UnreadParts]) -> IniFile:
    """The INI file; ``ValueError`` when it is not empty and has no section.
    The lines Firefox ignores are counted."""
    ini = parse_ini(content)
    ini.require_section()
    for number, text in ini.ignored:
        row_not_read(PartNotRead(f"line {number:d}: {text}"), "lines of the file", unread, "line(s)")
    return ini


def _ignored(ini: IniFile) -> List[Problem]:
    if not ini.ignored:
        return []
    number, text = ini.ignored[0]
    return [Problem(IGNORED_LINES, f"{len(ini.ignored):d} line(s)", f"first: line {number:d}: {text[:200]}")]


def _short(values: Mapping[str, str], key: str, problems: List[Problem]) -> Optional[str]:
    """The value of a key, cut at ``MAX_VALUE_LENGTH`` with a problem."""
    value = values.get(key)
    if value is None or len(value) <= MAX_VALUE_LENGTH:
        return value
    problems.append(Problem(
        SHORTENED, key, f"the value has {len(value):d} characters, the first {MAX_VALUE_LENGTH:d} are kept",
    ))
    return value[:MAX_VALUE_LENGTH]


def _flag(value: Optional[str]) -> Optional[int]:
    """``1`` is true for Firefox, every other value is not; None: no key."""
    return None if value is None else int(value == "1")


# ---------------------------------------------------------------------------
# profiles.ini and installs.ini
# ---------------------------------------------------------------------------

_PROFILE_KEYS = frozenset({"Name", "IsRelative", "Path", "Default", "StoreID", "ShowSelector"})
_INSTALL_KEYS = frozenset({"Default", "Locked"})
_GENERAL_KEYS = frozenset({"StartWithLastProfile", "Version"})
_INSTALL_PREFIX = "Install"


@dataclass(frozen=True)
class ProfileEntry:
    """A profile section of ``profiles.ini``."""

    section: str
    name: Optional[str]
    path: Optional[str]
    is_relative: Optional[int]
    is_default: Optional[int]
    store_id: Optional[str]
    show_selector: Optional[int]
    # Firefox reads the sections by their number and stops at a missing one
    behind_gap: bool = False


@dataclass(frozen=True)
class InstallEntry:
    """An installation: the hash of its folder and its default profile."""

    install_hash: str
    default_path: Optional[str]
    is_locked: Optional[int]


@dataclass
class ProfilesIniContent:
    """What a ``profiles.ini`` or ``installs.ini`` says."""

    profiles: List[ProfileEntry] = field(default_factory=list)
    installs: List[InstallEntry] = field(default_factory=list)
    start_with_last: Optional[int] = None
    problems: List[Problem] = field(default_factory=list)


def _unknown_keys(section: str, values: Mapping[str, str], known: Iterable[str]) -> List[Problem]:
    return [Problem(UNKNOWN_KEY, key, f"section {section}") for key in values if key not in known]


def parse_profiles_ini(content: bytes, *, unread: Optional[UnreadParts] = None) -> ProfilesIniContent:
    """Read a ``profiles.ini``."""
    ini = _read_ini(content, unread)
    result = ProfilesIniContent(problems=[*_ignored(ini), *_empty_sections(ini)])
    profiles = dict(profile_sections(ini))
    # The sections Firefox reaches: Profile0, Profile1, … up to a gap
    reached = set()
    while f"Profile{len(reached)}" in profiles:
        reached.add(f"Profile{len(reached)}")
    for section, values in ini.sections.items():
        if section in profiles:
            result.profiles.append(ProfileEntry(
                section=section,
                name=_short(values, "Name", result.problems),
                path=values.get("Path"),
                is_relative=_flag(values.get("IsRelative")),
                is_default=_flag(values.get("Default")),
                store_id=_short(values, "StoreID", result.problems),
                show_selector=_flag(values.get("ShowSelector")),
                behind_gap=section not in reached,
            ))
            result.problems.extend(_unknown_keys("ProfileN", values, _PROFILE_KEYS))
        elif section == "General":
            # Every value but 0 is true here (nsToolkitProfileService)
            start = values.get("StartWithLastProfile")
            result.start_with_last = None if start is None else int(start != "0")
            result.problems.extend(_unknown_keys(section, values, _GENERAL_KEYS))
        elif section.startswith(_INSTALL_PREFIX) and section != _INSTALL_PREFIX:
            result.installs.append(_install(section[len(_INSTALL_PREFIX):], values))
            result.problems.extend(_unknown_keys("Install", values, _INSTALL_KEYS))
        elif section != "BackgroundTasksProfiles":
            result.problems.append(Problem(UNKNOWN_KEY, f"[{section}]", "section"))
    if unread is not None:
        unread.raise_if_nothing(result.profiles, result.installs)
    result.problems = _limited(result.problems)
    return result


def _install(install_hash: str, values: Mapping[str, str]) -> InstallEntry:
    return InstallEntry(install_hash, values.get("Default"), _flag(values.get("Locked")))


def parse_installs_ini(content: bytes, *, unread: Optional[UnreadParts] = None) -> ProfilesIniContent:
    """Read an ``installs.ini``: every section is an installation. Firefox
    keeps it as a copy of the Install sections of ``profiles.ini``."""
    ini = _read_ini(content, unread)
    result = ProfilesIniContent(problems=[*_ignored(ini), *_empty_sections(ini)])
    for section, values in ini.sections.items():
        result.installs.append(_install(section, values))
        result.problems.extend(_unknown_keys("installation", values, _INSTALL_KEYS))
    if unread is not None:
        unread.raise_if_nothing(result.installs)
    result.problems = _limited(result.problems)
    return result


# ---------------------------------------------------------------------------
# compatibility.ini
# ---------------------------------------------------------------------------

_COMPATIBILITY_KEYS = frozenset({
    "LastVersion", "LastOSABI", "LastPlatformDir", "LastAppDir", "InvalidateCaches", "EncryptedDatabases",
})
_LAST_VERSION = re.compile(r"(?P<version>.+)_(?P<app>[^_/]*)/(?P<platform>[^_/]*)")


@dataclass
class Compatibility:
    """The version of Firefox that used a profile last."""

    last_version: Optional[str] = None
    app_build_id: Optional[str] = None
    platform_build_id: Optional[str] = None
    os_abi: Optional[str] = None
    platform_dir: Optional[str] = None
    app_dir: Optional[str] = None
    encrypted_databases: Optional[int] = None
    problems: List[Problem] = field(default_factory=list)

    def values(self) -> Dict[str, Any]:
        """The columns of ``firefox_profiles`` it fills."""
        return {
            "last_version": self.last_version,
            "app_build_id": self.app_build_id,
            "platform_build_id": self.platform_build_id,
            "os_abi": self.os_abi,
            "platform_dir": self.platform_dir,
            "app_dir": self.app_dir,
            "encrypted_databases": self.encrypted_databases,
        }


def parse_compatibility_ini(content: bytes, *, unread: Optional[UnreadParts] = None) -> Compatibility:
    """
    Read a ``compatibility.ini``.

    ``LastVersion`` is ``<version>_<build id of the application>/<build id of
    the platform>``. A value of another form is kept as it is.
    """
    ini = _read_ini(content, unread)
    values = ini.sections.get("Compatibility", {})
    if ini.headers and "Compatibility" not in ini.headers:
        missing = PartNotRead("the file has no section Compatibility")
        if unread is None:
            raise missing
        unread.add("Compatibility", missing)
    problems = [*_ignored(ini), *_empty_sections(ini)]
    result = Compatibility(
        os_abi=_short(values, "LastOSABI", problems),
        platform_dir=_short(values, "LastPlatformDir", problems),
        app_dir=_short(values, "LastAppDir", problems),
        encrypted_databases=_flag(values.get("EncryptedDatabases")),
        problems=problems,
    )
    last = _short(values, "LastVersion", problems)
    match = _LAST_VERSION.fullmatch(last or "")
    if match:
        result.last_version = match["version"]
        result.app_build_id = match["app"] or None
        result.platform_build_id = match["platform"] or None
    else:
        result.last_version = last
    result.problems.extend(_unknown_keys("Compatibility", values, _COMPATIBILITY_KEYS))
    result.problems.extend(
        Problem(UNKNOWN_KEY, f"[{section}]", "section") for section in ini.sections if section != "Compatibility"
    )
    if unread is not None:
        unread.raise_if_nothing(sum(value is not None for value in result.values().values()))
    result.problems = _limited(result.problems)
    return result


# ---------------------------------------------------------------------------
# containers.json
# ---------------------------------------------------------------------------

_FILE_KEYS = frozenset({"version", "lastUserContextId", "identities", "siteAssociations"})
_IDENTITY_KEYS = frozenset({
    "userContextId", "public", "icon", "color", "name", "policy", "policyId",
    "l10nID", "l10nId", "accessKey", "telemetryId",
})
_ASSOCIATION_KEYS = frozenset({"userContextId", "includeSubdomains"})
# The parts of the file, for what of it could not be read
_CONTAINERS = "containers"
_SITES = "sites of the containers"


@dataclass
class ContainersContent:
    """What a ``containers.json`` says; ``containers`` holds the columns of
    ``firefox_containers``."""

    containers: List[Dict[str, Any]] = field(default_factory=list)
    problems: List[Problem] = field(default_factory=list)


def _integer(value: Any) -> Optional[int]:
    if isinstance(value, bool) or not isinstance(value, int) or abs(value) > _MAX_INTEGER:
        return None
    return value


def _text(value: Any) -> Optional[str]:
    """A JSON string that SQLite can store: half a surrogate pair is replaced."""
    if not isinstance(value, str):
        return None
    return value.encode("utf-8", errors="replace").decode("utf-8")


def _boolean(value: Any) -> Optional[int]:
    return int(value) if isinstance(value, bool) else None


# Key of an identity -> column and reader. l10nID (up to version 4) and l10nId
# (version 5 to 7) are the same value under two names.
_IDENTITY_COLUMNS = (
    ("name", "name", _text),
    ("l10nID", "l10n_id", _text),
    ("l10nId", "l10n_id", _text),
    ("icon", "icon", _text),
    ("color", "color", _text),
    ("public", "is_public", _boolean),
    ("policy", "is_policy", _boolean),
    ("policyId", "policy_id", _text),
    ("accessKey", "access_key", _text),
    ("telemetryId", "telemetry_id", _integer),
)


def parse_containers_json(content: bytes, *, unread: Optional[UnreadParts] = None) -> ContainersContent:
    """
    Read a ``containers.json`` of any version (1 to 9 are known).

    Raises:
        ValueError: If the file is no JSON object with a list of containers
        PartNotRead: Something of it could not be read, and there is no
            container
    """
    try:
        data = json.loads(content.decode("utf-8-sig", errors="replace"))
    except RecursionError as exc:
        raise ValueError("the JSON text is nested too deep") from exc
    if not isinstance(data, dict) or not isinstance(data.get("identities"), list):
        raise ValueError("the file is no JSON object with a list of containers (identities)")

    result = ContainersContent()
    problems = [Problem(UNKNOWN_KEY, str(_text(key)), "file") for key in data if key not in _FILE_KEYS]
    version = _integer(data.get("version"))
    last_id = user_context_id_or_none(data.get("lastUserContextId"))
    for key, value in (("version", version), ("lastUserContextId", last_id)):
        if value is None and data.get(key) is not None:
            problems.append(Problem(WRONG_TYPE, key, "no valid number"))
            value_not_read(PartNotRead(f"{key} is no valid number"), _CONTAINERS, unread, "container(s)")
    associations, association_problems = _site_associations(data.get("siteAssociations"), unread)
    problems.extend(association_problems)

    numbers = set()
    for identity in data["identities"]:
        if not isinstance(identity, dict):
            problems.append(Problem(WRONG_TYPE, "identities", "an entry is no JSON object"))
            row_not_read(
                PartNotRead(f"the entry is {json_type(identity)}, not an object"), _CONTAINERS, unread, "container(s)",
            )
            continue
        number = identity.get("userContextId")
        number = None if isinstance(number, str) else user_context_id_or_none(number)
        if number is None:
            problems.append(Problem(WRONG_TYPE, "userContextId", "a container has no valid number"))
            row_not_read(
                PartNotRead("the container has no valid number (userContextId)"), _CONTAINERS, unread, "container(s)",
            )
            continue
        row: Dict[str, Any] = {
            "user_context_id": number,
            "file_version": version,
            "last_user_context_id": last_id,
        }
        for key, column, read in _IDENTITY_COLUMNS:
            if identity.get(key) is None:
                continue
            value = read(identity[key])
            if value is None:
                problems.append(Problem(WRONG_TYPE, key, f"container {number}"))
                value_not_read(
                    PartNotRead(f"{key} of container {number} is {json_type(identity[key])}"),
                    _CONTAINERS, unread, "container(s)",
                )
            else:
                row[column] = value
        if number in numbers:
            problems.append(Problem(WRONG_TYPE, "userContextId", f"container {number} is in the file more than once"))
        elif number in associations:
            row["site_associations"] = json.dumps(associations[number], ensure_ascii=False)
        problems.extend(
            Problem(UNKNOWN_KEY, str(_text(key)), "container") for key in identity if key not in _IDENTITY_KEYS
        )
        numbers.add(number)
        result.containers.append(row)

    for number in sorted(set(associations) - numbers):
        problems.append(Problem(
            WRONG_TYPE, "siteAssociations",
            f"{len(associations[number]):d} site(s) of container {number}, which the file does not have: "
            + ", ".join(str(site["site"]) for site in associations[number][:MAX_SITES_NAMED])[:MAX_VALUE_LENGTH],
        ))
    if unread is not None:
        unread.raise_if_nothing(result.containers)
    result.problems = _limited(problems)
    return result


def _site_associations(
    value: Any, unread: Optional[UnreadParts]
) -> Tuple[Dict[int, List[Dict[str, Any]]], List[Problem]]:
    """
    The sites that open in a container, by its number.

    ``{"example.org": 1}`` in version 8 of the file, ``{"example.org":
    {"userContextId": 1, "includeSubdomains": false}}`` from version 9 on.
    """
    result: Dict[int, List[Dict[str, Any]]] = {}
    problems: List[Problem] = []
    if value is None:
        return result, problems
    if not isinstance(value, dict):
        error = PartNotRead(f"siteAssociations is {json_type(value)}, not an object")
        if unread is None:
            raise error
        unread.add(_SITES, error)
        return result, [Problem(WRONG_TYPE, "siteAssociations", "no JSON object")]
    for host, target in value.items():
        subdomains = False
        if isinstance(target, dict):
            problems.extend(
                Problem(UNKNOWN_KEY, str(_text(key)), "siteAssociations")
                for key in target if key not in _ASSOCIATION_KEYS
            )
            subdomains = target.get("includeSubdomains")
            if subdomains is not None and not isinstance(subdomains, bool):
                # Stored as null: not known
                error = PartNotRead(f"includeSubdomains of {_text(host)} is {json_type(subdomains)}, not true or false")
                value_not_read(error, _SITES, unread, "site(s)")
                problems.append(Problem(WRONG_TYPE, "includeSubdomains", f"site {_text(host)}"))
                subdomains = None
            else:
                subdomains = subdomains is True
            target = target.get("userContextId")
        number = None if isinstance(target, str) else user_context_id_or_none(target)
        if number is None:
            problems.append(Problem(WRONG_TYPE, "siteAssociations", f"no valid container for {_text(host)}"))
            row_not_read(PartNotRead(f"no valid container for {_text(host)}"), _SITES, unread, "site(s)")
            continue
        result.setdefault(number, []).append({"site": _text(host), "include_subdomains": subdomains})
    return result, problems
