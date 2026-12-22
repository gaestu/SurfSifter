"""
Chromium Extensions state files: ``Secure Preferences`` and ``Preferences``.

The state of an extension (enabled or disabled and why, install and update
time, install location, permissions) is in the entry ``extensions.settings``
of a profile. Chrome and Edge on Windows and macOS keep it in
``Secure Preferences``; Chromium on Linux keeps it in ``Preferences`` (#160).
Both files of a profile are read:

- Where both hold an entry for an extension, the entry of
  ``Secure Preferences`` is taken as a whole, with no fields of the other.
  If the two differ in the state, an extraction warning names both files.
- Each entry records the file it came from (``state_source_path``).
- An extension that has no entry in either file has no state data: its state
  stays unknown (``enabled`` None).

The state of an entry (``read_extension_state``):

- ``state`` (older versions): 1 is enabled, any other number disabled.
- else ``disable_reasons``: an int bitmask (older versions) or a list of the
  same bit values (newer versions); empty or 0 is enabled, else disabled.
- else enabled: current Chromium removes ``state`` and an empty
  ``disable_reasons`` and reads such an entry as enabled.

A state file that cannot be read, is not JSON, has no object where
``extensions.settings`` is expected or whose entries cannot be read is
returned under ``failed_files``; the extractor ends the run ``partial`` with
the file named. A file that could be read is copied to the output folder,
also when it cannot be parsed. One file that fails does not stop the others.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple, TYPE_CHECKING

from .._patterns import (
    CHROMIUM_BROWSERS,
    get_artifact_patterns,
    get_patterns_for_root,
    searched_patterns_label,
    searched_patterns_line,
)
from ...._shared.listed_file_copy import remove_partial_output
from ...._shared.listed_file_read import read_listed_file
from .._parsers import extract_profile_from_path
from .._search_failures import report_failed_patterns
from ._schemas import (
    PATH_SEPARATOR,
    KNOWN_PREFERENCES_FIELDS,
    KNOWN_EXTENSION_STATES,
    KNOWN_INSTALL_LOCATIONS,
    get_unknown_disable_bits,
)
from ...._shared.timestamps import webkit_to_iso
from ._output_names import claim_name, output_prefix
from core.logging import get_logger

if TYPE_CHECKING:
    from core.evidence_fs import PathSearch
    from ....callbacks import ExtractorCallbacks
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

LOGGER = get_logger("extractors.browser.chromium.extensions.preferences")

# Preferences data of one extension in one profile folder on one partition:
# (partition_index, browser, profile folder, extension id) (#115)
PreferencesKey = Tuple[Optional[int], str, str, str]

PREFERENCES_NAME = "Preferences"
SECURE_PREFERENCES_NAME = "Secure Preferences"

# Kind of a state file, in the manifest and in the failures (#160)
KIND_PREFERENCES = "preferences"
KIND_SECURE_PREFERENCES = "secure_preferences"

# Name of the file of each kind, for notes and the run log
STATE_FILE_NAMES = {
    KIND_SECURE_PREFERENCES: SECURE_PREFERENCES_NAME,
    KIND_PREFERENCES: PREFERENCES_NAME,
}

# Ending of the output copy of each kind
_OUTPUT_SUFFIX = {
    KIND_PREFERENCES: "_Preferences.json",
    KIND_SECURE_PREFERENCES: "_Secure_Preferences.json",
}

# The largest disable reason bitmask a SQLite INTEGER holds; a larger value
# still disables the extension but is not stored
_MAX_STORED_BITMASK = (1 << 63) - 1

# Pattern key of the state files in CHROMIUM_ARTIFACTS
STATE_ARTIFACT = "extension_state"


def preferences_profile_dir(preferences_path: str) -> str:
    """Return the profile folder of a Preferences file: the folder it is in."""
    return preferences_path.rsplit(PATH_SEPARATOR, 1)[0] if PATH_SEPARATOR in preferences_path else ""


def preferences_key(
    partition_index: Optional[int], browser: str, profile_dir: str, extension_id: str,
) -> PreferencesKey:
    """Key of the Preferences data of one extension (#115)."""
    return (partition_index, browser, profile_dir, extension_id)


def state_file_kind(pattern: str) -> str:
    """Kind of the state file a pattern of ``extension_state`` finds."""
    name = pattern.rsplit(PATH_SEPARATOR, 1)[-1]
    return KIND_SECURE_PREFERENCES if name == SECURE_PREFERENCES_NAME else KIND_PREFERENCES


def state_file_patterns(
    browser: str, embedded_roots: Optional[List[str]] = None,
) -> List[Tuple[str, str]]:
    """
    (pattern, kind) of the state files (``extension_state`` in
    ``CHROMIUM_ARTIFACTS``) of a browser key, or of the embedded roots for
    ``chromium_embedded``.
    """
    patterns: List[str] = []
    if browser in CHROMIUM_BROWSERS:
        try:
            patterns.extend(get_artifact_patterns(browser, STATE_ARTIFACT))
        except ValueError:
            pass
    if embedded_roots:
        for root in embedded_roots:
            patterns.extend(get_patterns_for_root(root, STATE_ARTIFACT, flat_profile=False))
            patterns.extend(get_patterns_for_root(root, STATE_ARTIFACT, flat_profile=True))
    return [(pattern, state_file_kind(pattern)) for pattern in patterns]


def disable_reasons_bitmask(value: Any) -> Tuple[Optional[int], bool]:
    """
    Read ``disable_reasons``: an int bitmask (older versions) or a list of the
    bit values (newer versions, ``extension_prefs.cc``).

    Returns:
        (bitmask, disabled): the bitmask of the reasons (None if the value is
        neither an int nor a list) and whether the value disables the
        extension. A list item that is not an int is left out, as Chromium
        leaves it out; any int item disables, also one that is no known bit.
        A value below 0 or above what a SQLite INTEGER holds disables but is
        not part of the bitmask.
    """
    if isinstance(value, bool):
        return None, False
    if isinstance(value, int):
        # A value a SQLite INTEGER cannot hold is not stored (_MAX_STORED_BITMASK)
        return (value if 0 <= value <= _MAX_STORED_BITMASK else 0), value != 0
    if isinstance(value, list):
        bitmask = 0
        disabled = False
        for item in value:
            if isinstance(item, bool) or not isinstance(item, int):
                continue
            disabled = True
            if 0 < item <= _MAX_STORED_BITMASK:
                bitmask |= item
        return bitmask, disabled
    return None, False


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _storable_int(value: Any) -> bool:
    """An int a SQLite INTEGER column holds (0 to 2^63-1)."""
    return _is_int(value) and 0 <= value <= _MAX_STORED_BITMASK


def read_extension_state(settings: Dict[str, Any]) -> Tuple[Optional[int], int]:
    """
    State of one ``extensions.settings`` entry (#160).

    Returns:
        (enabled, disable_reasons): enabled 1 or 0, None when the entry holds
        a state field of a form that is not known; the bitmask of the
        disable reasons (0 for none).
    """
    bitmask, disabled_by_reasons = disable_reasons_bitmask(settings.get("disable_reasons"))
    reasons = bitmask or 0

    if "state" in settings:
        state = settings.get("state")
        if isinstance(state, bool) or not isinstance(state, int):
            return None, reasons
        return (1 if state == 1 else 0), reasons

    if "disable_reasons" in settings:
        if bitmask is None:
            return None, 0
        return (0 if disabled_by_reasons else 1), reasons

    # Current Chromium writes neither for an enabled extension
    return 1, 0


def _webkit_time(value: Any) -> Optional[str]:
    """A WebKit time of a Preferences field (a string or a number) as ISO."""
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return webkit_to_iso(int(value))
    except (ValueError, TypeError, OverflowError):
        return None


def parse_all_preferences(
    evidence_fs,
    browsers: List[str],
    output_dir: Path,
    callbacks: "ExtractorCallbacks",
    *,
    embedded_roots: Optional[List[str]] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    partition_index: Optional[int] = None,
    used_output_names: Optional[Set[str]] = None,
    discovery_notes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Parse the state files of all browsers on one partition.

    The filesystem is searched once for the state file patterns of all
    browsers and embedded roots (``EvidenceFS.search_paths``), not once per
    pattern (#225).

    Args:
        evidence_fs: Evidence filesystem interface (one partition)
        browsers: List of browser keys to search
        output_dir: Output directory for the copies of the files
        callbacks: Extractor callbacks for progress/logging
        warning_collector: Optional warning collector for schema discovery
        partition_index: Partition of ``evidence_fs``, recorded in the
            state data and in each parsed file
        used_output_names: Output names already used in this run; the names
            of the copies are added
        discovery_notes: If given, one note per browser and per embedded root
            whose patterns could not all be searched is added here, for
            ``record_discovery_notes`` (the run becomes partial); without it
            the note goes to the run log as a warning (#232)

    Returns:
        Dict with:
        - extensions: Dict[key, ext_data] where key = ``preferences_key()``
          (partition, browser, profile folder, extension id)
        - files_parsed: the state files copied (``file_kind`` names the
          kind; ``parse_error`` is set for a file that could not be parsed)
        - failed_files: the state files that could not be read or parsed,
          each with ``source_path``, ``partition_index``, ``file_kind`` and
          ``error``
    """
    result: Dict[str, Any] = {
        "extensions": {},
        "files_parsed": [],
        "failed_files": [],
    }
    # The patterns of a browser can give one file twice (with and without a
    # leading "/"); it is parsed and copied once (#115)
    seen_paths: Set[Tuple[str, str]] = set()

    keys: List[Tuple[str, Optional[List[str]]]] = [
        (browser_key, None) for browser_key in browsers if browser_key in CHROMIUM_BROWSERS
    ]
    if embedded_roots:
        keys.append(("chromium_embedded", embedded_roots))

    search = evidence_fs.search_paths([
        pattern
        for browser_key, roots in keys
        for pattern, _kind in state_file_patterns(browser_key, roots)
    ])

    for browser_key, roots in keys:
        browser_result = parse_browser_preferences(
            evidence_fs,
            browser_key,
            output_dir,
            callbacks,
            embedded_roots=roots,
            warning_collector=warning_collector,
            partition_index=partition_index,
            used_output_names=used_output_names,
            seen_paths=seen_paths,
            search=search,
            discovery_notes=discovery_notes,
        )
        result["extensions"].update(browser_result.get("extensions", {}))
        result["files_parsed"].extend(browser_result.get("files_parsed", []))
        result["failed_files"].extend(browser_result.get("failed_files", []))

    LOGGER.info(
        "Parsed %d state files, found %d extension settings",
        len(result["files_parsed"]),
        len(result["extensions"]),
    )
    return result


def parse_browser_preferences(
    evidence_fs,
    browser: str,
    output_dir: Path,
    callbacks: "ExtractorCallbacks",
    *,
    embedded_roots: Optional[List[str]] = None,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    partition_index: Optional[int] = None,
    used_output_names: Optional[Set[str]] = None,
    seen_paths: Optional[Set[Tuple[str, str]]] = None,
    search: Optional["PathSearch"] = None,
    discovery_notes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Parse the state files (``Secure Preferences``, ``Preferences``) of one
    browser key on one partition.

    Args:
        evidence_fs: Evidence filesystem interface (one partition)
        browser: Browser key
        output_dir: Output directory for the copies of the files
        callbacks: Extractor callbacks for progress/logging
        warning_collector: Optional warning collector for schema discovery
        partition_index: Partition of ``evidence_fs``
        used_output_names: Output names already used in this run
        seen_paths: (browser, path) of the files already parsed on this
            partition; a file in it is skipped, a parsed one is added
        search: A search of ``evidence_fs`` that holds the patterns of
            ``state_file_patterns(browser, embedded_roots)``
            (``EvidenceFS.search_paths``); without it they are searched here
        discovery_notes: See ``parse_all_preferences``

    Returns:
        Dict with ``extensions`` (the entry of ``Secure Preferences`` where
        both files hold one), ``files_parsed`` and ``failed_files``
    """
    result: Dict[str, Any] = {
        "extensions": {},
        "files_parsed": [],
        "failed_files": [],
    }
    entries: Dict[str, Dict[PreferencesKey, Dict[str, Any]]] = {
        KIND_SECURE_PREFERENCES: {},
        KIND_PREFERENCES: {},
    }
    if seen_paths is None:
        seen_paths = set()

    patterns = state_file_patterns(browser, embedded_roots)
    if search is None:
        search = evidence_fs.search_paths([pattern for pattern, _kind in patterns])
    if patterns:
        callbacks.on_log(
            searched_patterns_line(
                searched_patterns_label(browser), "extension state file",
                [pattern for pattern, _kind in patterns], search,
            ),
            "info",
        )

    # One note for the browser, or for each embedded root (#232)
    if embedded_roots:
        searched = [
            (f"Embedded root '{root}'", state_file_patterns(browser, [root])) for root in embedded_roots
        ]
    else:
        searched = [(searched_patterns_label(browser), patterns)]
    for label, label_patterns in searched:
        report_failed_patterns(
            label, "extension state file", [pattern for pattern, _kind in label_patterns],
            search.errors, discovery_notes, callbacks,
        )

    for pattern, kind in patterns:
        # A pattern that failed has no paths; it is in the note
        for path_str in search.paths[pattern]:
            if callbacks.is_cancelled():
                return result

            if (browser, path_str) in seen_paths:
                continue
            seen_paths.add((browser, path_str))

            try:
                parsed = _parse_single_preferences_file(
                    evidence_fs,
                    path_str,
                    browser,
                    output_dir,
                    callbacks,
                    file_kind=kind,
                    warning_collector=warning_collector,
                    partition_index=partition_index,
                    used_output_names=used_output_names,
                )
            except Exception as e:
                # One file that fails does not stop the others
                LOGGER.debug("Failed to parse %s: %s", path_str, e, exc_info=True)
                parsed = {
                    "extensions": {},
                    "file_info": None,
                    "failure": {
                        "source_path": path_str,
                        "partition_index": partition_index,
                        "file_kind": kind,
                        "error": f"the file could not be parsed: {e}",
                    },
                }

            entries[kind].update(parsed["extensions"])
            if parsed.get("file_info"):
                result["files_parsed"].append(parsed["file_info"])
            if parsed.get("failure"):
                result["failed_files"].append(parsed["failure"])

    result["extensions"] = combine_state_entries(
        entries[KIND_SECURE_PREFERENCES],
        entries[KIND_PREFERENCES],
        warning_collector=warning_collector,
    )
    return result


def combine_state_entries(
    secure_entries: Dict[PreferencesKey, Dict[str, Any]],
    plain_entries: Dict[PreferencesKey, Dict[str, Any]],
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
) -> Dict[PreferencesKey, Dict[str, Any]]:
    """
    Entries of both files of a profile: the entry of ``Secure Preferences``
    as a whole where both hold one (#160). A difference in the state is
    recorded as an extraction warning that names both files.
    """
    combined = dict(plain_entries)
    for key, secure in secure_entries.items():
        plain = plain_entries.get(key)
        if (
            plain is not None
            and warning_collector is not None
            and (plain.get("enabled"), plain.get("disable_reasons"))
            != (secure.get("enabled"), secure.get("disable_reasons"))
        ):
            warning_collector.add_warning(
                warning_type="schema_mismatch",
                category="json",
                severity="warning",
                artifact_type="extensions",
                source_file=secure.get("state_source_path"),
                item_name="extensions.settings.state",
                item_value=(
                    f"Secure Preferences: enabled={secure.get('enabled')}, "
                    f"disable_reasons={secure.get('disable_reasons')}; "
                    f"Preferences: enabled={plain.get('enabled')}, "
                    f"disable_reasons={plain.get('disable_reasons')}"
                ),
                context_json={
                    "extension_id": key[3],
                    "used": secure.get("state_source_path"),
                    "not_used": plain.get("state_source_path"),
                },
            )
        combined[key] = secure
    return combined


def _parse_single_preferences_file(
    evidence_fs,
    path_str: str,
    browser: str,
    output_dir: Path,
    callbacks: "ExtractorCallbacks",
    *,
    file_kind: str = KIND_PREFERENCES,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    partition_index: Optional[int] = None,
    used_output_names: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    """
    Parse one state file.

    Returns:
        Dict with ``extensions`` (entries by key), ``file_info`` (the copy,
        None if the file could not be read or copied) and ``failure`` (None,
        or the file and the error when it could not be read or parsed)
    """
    result: Dict[str, Any] = {
        "extensions": {},
        "file_info": None,
        "failure": None,
    }

    def failed(error: str) -> Dict[str, Any]:
        result["failure"] = {
            "source_path": path_str,
            "partition_index": partition_index,
            "file_kind": file_kind,
            "error": error,
        }
        return result

    try:
        # Found by a search of the partition, not by a file list row: read
        # by its path (#227)
        read = read_listed_file(evidence_fs, path_str)
        content = read.content
    except Exception as e:
        LOGGER.debug("Failed to read %s: %s", path_str, e)
        return failed(f"the file could not be read: {e}")

    profile = _extract_profile_from_preferences_path(path_str)
    profile_dir = preferences_profile_dir(path_str)

    # The copy is kept also when the file cannot be parsed; the name holds
    # the partition and the path, so the copy of another partition or user is
    # kept (#115)
    pref_filename = claim_name(
        output_prefix(browser, profile, partition_index, path_str),
        used_output_names,
        _OUTPUT_SUFFIX[file_kind],
    )
    pref_dest = output_dir / pref_filename
    try:
        pref_dest.write_bytes(content)
    except OSError as e:
        LOGGER.debug("Failed to copy %s: %s", path_str, e)
        failed(f"the file could not be copied: {e}")
        # A partly written copy is removed; one that stays is named (#135)
        if not remove_partial_output(pref_dest):
            result["failure"]["local_path"] = str(pref_dest)
        return result

    file_info: Dict[str, Any] = {
        "source_path": path_str,
        "dest_path": str(pref_dest),
        "browser": browser,
        "profile": profile,
        "partition_index": partition_index,
        "file_kind": file_kind,
        "size_bytes": len(content),
        "md5": hashlib.md5(content).hexdigest(),
        "sha256": hashlib.sha256(content).hexdigest(),
        "extension_count": 0,
        "parse_error": None,
        **read.record(),
    }
    result["file_info"] = file_info

    try:
        prefs = json.loads(content.decode("utf-8", errors="replace"))
    except (ValueError, RecursionError) as e:
        # ValueError: JSONDecodeError, and also a number too long to convert
        LOGGER.debug("Failed to parse JSON of %s: %s", path_str, e)
        if warning_collector:
            warning_collector.add_json_parse_error(filename=path_str, error=str(e))
        file_info["parse_error"] = f"not JSON: {e}"
        return failed(file_info["parse_error"])

    if not isinstance(prefs, dict):
        file_info["parse_error"] = "the file is not a JSON object"
        return failed(file_info["parse_error"])
    extensions_section = prefs.get("extensions", {})
    if not isinstance(extensions_section, dict):
        file_info["parse_error"] = "the entry extensions is not a JSON object"
        return failed(file_info["parse_error"])
    ext_settings = extensions_section.get("settings", {})
    if not isinstance(ext_settings, dict):
        file_info["parse_error"] = "the entry extensions.settings is not a JSON object"
        return failed(file_info["parse_error"])

    file_info["extension_count"] = len(ext_settings)

    try:
        for ext_id, settings in ext_settings.items():
            if not isinstance(settings, dict):
                if warning_collector:
                    warning_collector.add_warning(
                        warning_type="json_type_mismatch",
                        category="json",
                        severity="warning",
                        artifact_type="extensions",
                        source_file=path_str,
                        item_name="extensions.settings",
                        item_value=type(settings).__name__,
                        context_json={"extension_id": ext_id},
                    )
                continue

            # Skip component/internal extensions (location 5)
            location = settings.get("location", 0)
            if _is_int(location) and location == 5:
                continue

            if warning_collector:
                _check_unknown_preferences_fields(settings, ext_id, path_str, warning_collector)

            key = preferences_key(partition_index, browser, profile_dir, ext_id)
            enabled, disable_reasons = read_extension_state(settings)

            if warning_collector:
                _check_state_values(settings, ext_id, path_str, location, disable_reasons, warning_collector)

            # install_time: the first install time where the entry has it (newer
            # versions), else install_time (older versions: the time of the last
            # install or update); update_time: last_update_time (#160)
            install_time_utc = _webkit_time(settings.get("first_install_time"))
            if install_time_utc is None:
                install_time_utc = _webkit_time(settings.get("install_time"))

            result["extensions"][key] = {
                "browser": browser,
                "profile": profile,
                "extension_id": ext_id,
                "enabled": enabled,
                "state": settings.get("state"),
                "disable_reasons": disable_reasons,
                "install_location": location if _storable_int(location) else None,
                "from_webstore": 1 if settings.get("from_webstore", False) else 0,
                "install_time_utc": install_time_utc,
                "update_time_utc": _webkit_time(settings.get("last_update_time")),
                "granted_permissions": settings.get("granted_permissions"),
                "active_permissions": settings.get("active_permissions"),
                # Old key name, kept for readers of manifests before #160;
                # it also names a Secure Preferences file now
                "preferences_path": path_str,
                "state_source_path": path_str,
                "state_source_kind": file_kind,
                "partition_index": partition_index,
            }
    except Exception as e:
        # An entry of a form the parser does not handle: the state of the
        # file is not used, its copy stays with its hash
        LOGGER.debug("Failed to read the entries of %s: %s", path_str, e, exc_info=True)
        result["extensions"] = {}
        file_info["parse_error"] = f"the entries of extensions.settings could not be read: {e}"
        return failed(file_info["parse_error"])

    callbacks.on_log(
        f"Parsed {browser}/{profile} {STATE_FILE_NAMES[file_kind]}: "
        f"{len(ext_settings):d} extensions",
        "info",
    )
    return result


def _check_state_values(
    settings: Dict[str, Any],
    ext_id: str,
    path_str: str,
    location: Any,
    disable_reasons: int,
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """Record values of an entry that are not known as extraction warnings."""
    def unknown(item_name: str, item_value: Any, context: Dict[str, Any]) -> None:
        warning_collector.add_warning(
            warning_type="unknown_enum_value",
            category="json",
            severity="info",
            artifact_type="extensions",
            source_file=path_str,
            item_name=item_name,
            item_value=str(item_value),
            context_json=context,
        )

    state = settings.get("state")
    if "state" in settings and (not _is_int(state) or state not in KNOWN_EXTENSION_STATES):
        unknown("state", str(state)[:200], {"extension_id": ext_id})

    raw = settings.get("disable_reasons")
    bitmask, disabled_by_reasons = disable_reasons_bitmask(raw)
    if "disable_reasons" in settings:
        items = raw if isinstance(raw, list) else [raw]
        if bitmask is None or any(
            not _is_int(i) or not 0 <= i <= _MAX_STORED_BITMASK or (isinstance(raw, list) and i == 0)
            for i in items
        ):
            unknown("disable_reasons", str(raw)[:200], {"extension_id": ext_id})

    # Older versions write both; the state decides. Where the two disagree,
    # current Chromium (which reads only the reasons) would show the other
    # state, so it is recorded (#160)
    if (
        "state" in settings and _is_int(state) and state in (0, 1)
        and "disable_reasons" in settings and bitmask is not None
        and (state == 1) == disabled_by_reasons
    ):
        warning_collector.add_warning(
            warning_type="schema_mismatch",
            category="json",
            severity="warning",
            artifact_type="extensions",
            source_file=path_str,
            item_name="extensions.settings.state",
            item_value=f"state={state:d}, disable_reasons={str(raw)[:200]}",
            context_json={"extension_id": ext_id, "used": "state"},
        )

    if not _storable_int(location) or location not in KNOWN_INSTALL_LOCATIONS:
        unknown("location", str(location)[:200], {"extension_id": ext_id})

    for bit in get_unknown_disable_bits(disable_reasons):
        unknown(
            "disable_reasons_bit", bit,
            {"extension_id": ext_id, "full_bitmask": disable_reasons},
        )


def _extract_profile_from_preferences_path(path_str: str) -> str:
    """
    Extract profile name from a Preferences file path.

    Args:
        path_str: Full path to Preferences file

    Returns:
        Profile name (e.g., "Default", "Profile 1")
    """
    return extract_profile_from_path(path_str) or "Default"


def _check_unknown_preferences_fields(
    settings: Dict[str, Any],
    ext_id: str,
    source_file: str,
    warning_collector: "ExtractionWarningCollector",
) -> None:
    """
    Check extension settings for unknown fields and record as warnings.

    Args:
        settings: Extension settings dict from Preferences
        ext_id: Extension ID for context
        source_file: Source file path
        warning_collector: Warning collector instance
    """
    from extractors._shared.extraction_warnings import (
        CATEGORY_JSON,
        SEVERITY_INFO,
    )

    for key in settings.keys():
        if key not in KNOWN_PREFERENCES_FIELDS:
            warning_collector.add_warning(
                warning_type="json_unknown_key",
                category=CATEGORY_JSON,
                severity=SEVERITY_INFO,
                artifact_type="extensions",
                source_file=source_file,
                item_name=f"extensions.settings.{key}",
                item_value=str(type(settings[key]).__name__),
                context_json={"extension_id": ext_id},
            )


def merge_preferences_data(
    extensions: List[Dict[str, Any]],
    preferences_data: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """
    Merge the state data into the extensions discovered from manifests.

    The state files give the state of an extension (enabled or disabled and
    the disable reasons), install and update time, install location, whether
    it came from the web store, the granted permissions and the file the
    state came from. An extension without an entry keeps the state unknown
    (``enabled`` None, #160).

    State data is merged only into an extension of the same browser,
    profile folder and partition (#115): the same extension at the same path
    on another partition, or in the profile of another user with the same
    profile name, keeps its own data.

    Args:
        extensions: List of extension dicts from manifest discovery, with
            ``profile_dir`` and ``partition_index`` set
        preferences_data: Dict with extensions key from the state files

    Returns:
        List of extensions with merged state data
    """
    pref_extensions = preferences_data.get("extensions", {})

    for ext in extensions:
        # Set by discovery from the manifest path
        profile_dir = ext.get("profile_dir")
        if profile_dir is None:
            continue
        key = preferences_key(
            ext.get("partition_index"), ext["browser"], profile_dir, ext["extension_id"]
        )

        if key in pref_extensions:
            pref_data = pref_extensions[key]

            ext["enabled"] = pref_data.get("enabled")
            ext["disable_reasons"] = pref_data.get("disable_reasons", 0)
            ext["install_location"] = pref_data.get("install_location")
            ext["from_webstore"] = pref_data.get("from_webstore")
            ext["granted_permissions"] = pref_data.get("granted_permissions")

            # The state files give the install time (more accurate)
            if pref_data.get("install_time_utc"):
                ext["install_time_utc"] = pref_data["install_time_utc"]
            if pref_data.get("update_time_utc"):
                ext["update_time_utc"] = pref_data["update_time_utc"]

            ext["preferences_path"] = pref_data.get("preferences_path")
            ext["state_source_path"] = pref_data.get("state_source_path")
            ext["state_source_kind"] = pref_data.get("state_source_kind")

            LOGGER.debug(
                "Merged state data for %s: enabled=%s, location=%s",
                ext["extension_id"],
                ext["enabled"],
                ext.get("install_location"),
            )

    return extensions
