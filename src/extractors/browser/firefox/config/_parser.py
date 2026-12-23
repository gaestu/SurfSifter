"""Curated Firefox prefs.js and user.js parser."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, Tuple

from extractors._shared.unread_parts import PartNotRead, TextLimit, UnreadParts, row_not_read

# The part of the file, for what of it could not be read
_PART = "preferences"

# What a row counts of the ``TextLimit`` beside its texts: a statement can have
# 40 characters, its row takes over a thousand bytes
_ROW_SIZE = 1000

# What a statement that sets a preference of the user starts with, whole or not
_USER_PREF = re.compile(r"user_pref\b")

# What has a meaning of its own between the statements of a preferences file.
# Firefox's parser (modules/libpref/parser/src/lib.rs) takes strings in double
# and in single quotes, and the comments "# ...", "// ..." and "/* ... */".
TOKEN_PATTERN = re.compile(r"""["'#;]|//|/\*""")
QUOTE_OR_ESCAPE = {quote: re.compile(rf"[{quote}\\]") for quote in "\"'"}
NEXT_PREF_LINE_PATTERN = re.compile(r"\n(?=[ \t]*user_pref[ \t]*\()")
# What stands behind a string that did end. Not a comma after a single quote:
# an apostrophe in a later value ("Bob', Ann") would pass for the end
AFTER_STRING_PATTERN = {
    '"': re.compile(r"\s*(?:[,)#]|//|/\*)"),
    "'": re.compile(r"\s*(?:[)#]|//|/\*)"),
}
USER_PREF_START_PATTERN = re.compile(r"\s*user_pref\s*\(\s*(?=\")")
STATEMENT_PREFIX_PATTERN = re.compile(r"^\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\(")
INTEGER_PATTERN = re.compile(r"^-?[0-9]+$")


@dataclass(frozen=True)
class PrefSpec:
    """Allowlisted Firefox preference specification."""

    key_pattern: str
    config_key: str
    category: str


ALLOWLIST: Tuple[PrefSpec, ...] = (
    PrefSpec("browser.startup.homepage", "startup_homepage", "startup"),
    PrefSpec("browser.startup.page", "startup_page", "startup"),
    PrefSpec("browser.sessionstore.resume_from_crash", "session_resume_from_crash", "startup"),
    PrefSpec("browser.startup.homepage_override.mstone", "startup_override_mstone", "startup"),
    PrefSpec("browser.download.dir", "download_directory", "download"),
    PrefSpec("browser.download.folderList", "download_folder_list", "download"),
    PrefSpec("browser.download.useDownloadDir", "download_use_default_directory", "download"),
    PrefSpec("browser.helperApps.alwaysAsk.force", "helper_apps_always_ask_force", "download"),
    PrefSpec("browser.helperApps.neverAsk.saveToDisk", "helper_apps_never_ask_save_to_disk", "download"),
    PrefSpec("browser.helperApps.neverAsk.openFile", "helper_apps_never_ask_open_file", "download"),
    PrefSpec("browser.search.defaultenginename", "search_default_engine", "search"),
    PrefSpec("browser.search.region", "search_region", "search"),
    # The name up to Firefox 140 at least, and the one of today
    PrefSpec("browser.search.separatePrivateDefault", "search_separate_private_default", "search"),
    PrefSpec("browser.search.separatePrivateDefault.enabled", "search_separate_private_default", "search"),
    PrefSpec("browser.search.suggest.enabled", "search_suggestions_enabled", "search"),
    PrefSpec("browser.urlbar.suggest.searches", "urlbar_search_suggestions", "search"),
    PrefSpec("network.proxy.type", "proxy_type", "network"),
    PrefSpec("network.proxy.http", "proxy_http_host", "network"),
    PrefSpec("network.proxy.http_port", "proxy_http_port", "network"),
    PrefSpec("network.proxy.ssl", "proxy_ssl_host", "network"),
    PrefSpec("network.proxy.ssl_port", "proxy_ssl_port", "network"),
    PrefSpec("network.proxy.socks", "proxy_socks_host", "network"),
    PrefSpec("network.proxy.socks_port", "proxy_socks_port", "network"),
    PrefSpec("network.proxy.socks_version", "proxy_socks_version", "network"),
    PrefSpec("network.proxy.socks_remote_dns", "proxy_socks_remote_dns", "network"),
    PrefSpec("network.proxy.autoconfig_url", "proxy_autoconfig_url", "network"),
    PrefSpec("network.trr.mode", "doh_mode", "network"),
    PrefSpec("network.trr.uri", "doh_uri", "network"),
    PrefSpec("network.trr.bootstrapAddress", "doh_bootstrap_address", "network"),
    PrefSpec("network.trr.excluded-domains", "doh_excluded_domains", "network"),
    PrefSpec("browser.privatebrowsing.autostart", "private_browsing_autostart", "privacy"),
    PrefSpec("places.history.enabled", "history_enabled", "privacy"),
    PrefSpec("network.cookie.cookieBehavior", "cookie_behavior", "privacy"),
    PrefSpec("privacy.clearOnShutdown.*", "privacy_clear_on_shutdown", "privacy"),
    PrefSpec("privacy.sanitize.*", "privacy_sanitize", "privacy"),
    PrefSpec("privacy.donottrackheader.enabled", "do_not_track_enabled", "privacy"),
    PrefSpec("privacy.globalprivacycontrol.enabled", "global_privacy_control_enabled", "privacy"),
    PrefSpec("dom.security.https_only_mode*", "https_only_mode", "security"),
    PrefSpec("security.tls.version.min", "tls_version_min", "security"),
    PrefSpec("security.tls.version.max", "tls_version_max", "security"),
    PrefSpec("security.enterprise_roots.enabled", "enterprise_roots_enabled", "security"),
    PrefSpec("security.mixed_content.block_active_content", "mixed_content_block_active", "security"),
    PrefSpec("security.mixed_content.block_display_content", "mixed_content_block_display", "security"),
    PrefSpec("network.http.referer.defaultPolicy", "referrer_default_policy", "security"),
    PrefSpec("media.peerconnection.enabled", "webrtc_enabled", "webrtc"),
    PrefSpec("media.peerconnection.ice.proxy_only", "webrtc_ice_proxy_only", "webrtc"),
    PrefSpec("media.peerconnection.ice.default_address_only", "webrtc_default_address_only", "webrtc"),
    PrefSpec("media.peerconnection.ice.no_host", "webrtc_no_host", "webrtc"),
    PrefSpec("xpinstall.signatures.required", "xpinstall_signatures_required", "extensions"),
    PrefSpec("extensions.autoDisableScopes", "extensions_auto_disable_scopes", "extensions"),
    PrefSpec("extensions.enabledScopes", "extensions_enabled_scopes", "extensions"),
    PrefSpec("extensions.update.enabled", "extensions_update_enabled", "extensions"),
    PrefSpec("toolkit.telemetry.enabled", "telemetry_enabled", "telemetry"),
    PrefSpec("toolkit.telemetry.unified", "telemetry_unified", "telemetry"),
    PrefSpec("toolkit.telemetry.archive.enabled", "telemetry_archive_enabled", "telemetry"),
    PrefSpec("datareporting.healthreport.uploadEnabled", "healthreport_upload_enabled", "telemetry"),
    PrefSpec("datareporting.policy.dataSubmissionEnabled", "data_submission_enabled", "telemetry"),
    PrefSpec("services.sync.prefs.sync.*", "sync_pref_indicator", "sync"),
)


def parse_firefox_pref_file(
    raw_text: str,
    *,
    browser: str,
    profile: str,
    source_path: str,
    run_id: str,
    config_type: str,
    partition_index: Optional[int] = None,
    fs_type: Optional[str] = None,
    logical_path: Optional[str] = None,
    forensic_path: Optional[str] = None,
    warning_collector: Optional[Any] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse allowlisted Firefox user preference entries from prefs.js/user.js.

    A statement that cannot be read is counted in ``unread`` (#233); without
    it the first one raises ``PartNotRead``. A preference that is not on the
    list is left out by design, and what a file in the folder of an add-on
    holds beside ``user_pref`` is no fault.
    """
    records: List[Dict[str, Any]] = []
    parsed_entries: List[Tuple[str, Optional[str], str, str, int]] = []
    limit = TextLimit(len(raw_text))
    of_add_on = _is_of_add_on(source_path, profile)

    for line_no, statement in _split_statements(raw_text):
        stripped = statement.strip()
        if not stripped.strip("; \t\r\n"):
            continue

        parsed = _parse_user_pref_statement(stripped)
        if parsed is None:
            _record_statement_warning(
                warning_collector,
                source_path=source_path,
                config_type=config_type,
                statement=stripped,
                line_no=line_no,
            )
            if not of_add_on or _USER_PREF.match(stripped):
                row_not_read(
                    PartNotRead(f"the statement in line {line_no} is no user_pref with a name and a value"),
                    _PART, unread, "statement(s)",
                )
            continue

        key, value = parsed
        matched_spec = _match_allowlist(key)
        if matched_spec is None:
            continue

        try:
            # The key is in the row twice: as it is, and in the note
            limit.take_size(_ROW_SIZE + 2 * len(key) + len(value or ""))
        except ValueError as error:
            row_not_read(error, _PART, unread, "statement(s)")
            continue

        parsed_entries.append((
            key,
            value,
            matched_spec.config_key,
            matched_spec.category,
            line_no,
        ))

    key_counts: Dict[str, int] = {}
    for key, _, _, _, _ in parsed_entries:
        key_counts[key] = key_counts.get(key, 0) + 1

    for key, value, config_key, category, line_no in parsed_entries:
        records.append({
            "run_id": run_id,
            "browser": browser,
            "profile": profile,
            "config_type": config_type,
            "config_key": config_key if "*" not in config_key else key,
            "config_value": value,
            "value_count": key_counts.get(key, 1),
            "source_path": source_path,
            "partition_index": partition_index,
            "fs_type": fs_type,
            "logical_path": logical_path or source_path,
            "forensic_path": forensic_path,
            "notes": f"pref_key={key}; category={category}; line={line_no}",
        })

    return records


def _is_of_add_on(path: str, profile: str) -> bool:
    """Whether the file lies in the folder ``extensions`` of the profile. An
    add-on has files of the same name there: its own scripts or defaults, not
    the settings of the browser."""
    return f"/{profile}/extensions/".lower() in path.replace("\\", "/").lower()


def _split_statements(content: str) -> Iterator[Tuple[int, str]]:
    """
    Split the text of a preferences file into its statements.

    A statement ends with a semicolon. Comments are left out; a comment mark
    inside a string is a part of the string (#258).

    Firefox reads nothing after a comment or a string that never ends. Here
    such a one costs only its own statement, because the lines behind it are
    evidence too: the comment ends with its line, the string before the next
    line that starts with ``user_pref(``. The statement it cuts off is given
    as it is, so that the caller can report it.

    Yields:
        The line in which each statement starts, and its text
    """
    # The statement being read: its text without comments, and where it starts
    parts: List[str] = []
    started: Optional[int] = None
    # The line of a position; asked for in the order of the text only
    line, counted_to = 1, 0

    def take(begin: int, end: int) -> None:
        nonlocal started
        text = content[begin:end]
        if started is None and text.strip():
            started = begin + len(text) - len(text.lstrip())
        parts.append(text)

    def close() -> Iterator[Tuple[int, str]]:
        """The statement that ends here, if there is one."""
        nonlocal started, line, counted_to
        statement = "".join(parts).strip()
        begun = started
        parts.clear()
        started = None
        if begun is not None:
            line += content.count("\n", counted_to, begun)
            counted_to = begun
            yield line, statement

    def line_end(position: int) -> int:
        end = content.find("\n", position)
        return len(content) if end < 0 else end

    string_ends = _StringEnds(content)
    comments_end = True
    taken = position = 0
    while token := TOKEN_PATTERN.search(content, position):
        kind = token.group()
        if kind == ";":
            take(taken, token.end())
            yield from close()
            taken = position = token.end()
        elif kind in ("#", "//"):
            take(taken, token.start())
            taken = position = line_end(token.end())
        elif kind == "/*":
            end = content.find("*/", token.end()) if comments_end else -1
            if end >= 0:
                take(taken, token.start())
                parts.append(" ")
                taken = position = end + 2
            else:
                # Not looked for again: there is none behind this one either
                comments_end = False
                end = line_end(token.end())
                take(taken, end)
                yield from close()
                taken = position = end
        else:
            end, ends_well = string_ends.after(kind, token.end())
            next_pref = NEXT_PREF_LINE_PATTERN.search(
                content, token.end(), len(content) if end is None else end
            )
            if next_pref and not ends_well:
                # What would end the string starts one of a later preference
                take(taken, next_pref.end())
                yield from close()
                taken = position = next_pref.end()
            else:
                position = len(content) if end is None else end

    take(taken, len(content))
    yield from close()


def _string_end(content: str, start: int, quote: str) -> Optional[int]:
    """The position after the quote that ends the string whose text begins at
    ``start``; None if it never ends."""
    position = start
    while found := QUOTE_OR_ESCAPE[quote].search(content, position):
        if found.group() == quote:
            return found.end()
        # The character after a backslash is part of the string
        position = found.end() + 1
    return None


class _StringEnds:
    """
    Finds the ends of the strings of a text, each part of it read once.

    The splitter goes back when a string did not end where it should. A text
    made of such strings would be read to its end again for each of them. A
    string that starts inside one read before, with the same quote, has the
    same end: the quote it starts with was an escaped one there.
    """

    def __init__(self, content: str) -> None:
        self._content = content
        # quote -> start and end of the last string looked at, and whether
        # what follows it is what follows a string
        self._known: Dict[str, Tuple[int, Optional[int], bool]] = {}

    def after(self, quote: str, start: int) -> Tuple[Optional[int], bool]:
        """``_string_end`` for a string whose text begins at ``start``, and
        whether the text goes on there as it does after a string."""
        if quote in self._known:
            known_start, end, ends_well = self._known[quote]
            if known_start <= start and (end is None or start < end):
                return end, ends_well
        end = _string_end(self._content, start, quote)
        ends_well = end is not None and AFTER_STRING_PATTERN[quote].match(self._content, end) is not None
        self._known[quote] = (start, end, ends_well)
        return end, ends_well


def _parse_user_pref_statement(statement: str) -> Optional[Tuple[str, Optional[str]]]:
    """Key and value of ``user_pref("key", value);``, None for anything else."""
    start = USER_PREF_START_PATTERN.match(statement)
    if not start:
        return None
    key_end = _string_end(statement, start.end() + 1, '"')
    if key_end is None:
        return None

    # From the end inwards, not with one expression: its time would grow with
    # the square of a long run of spaces
    rest = statement[key_end:].strip()
    if not rest.startswith(",") or not rest.endswith(";"):
        return None
    rest = rest[1:-1].rstrip()
    if not rest.endswith(")"):
        return None
    raw_value = rest[:-1].strip()

    try:
        key = _parse_string_literal(statement[start.end():key_end])
        value = _parse_pref_value(raw_value)
    except ValueError:
        return None
    if value is None and raw_value.lower() != "null":
        return None

    return key, value


def _parse_pref_value(raw_value: str) -> Optional[str]:
    lower = raw_value.lower()
    if lower == "true":
        return "true"
    if lower == "false":
        return "false"
    if lower == "null":
        return None
    if INTEGER_PATTERN.match(raw_value):
        return str(int(raw_value))
    # One string and nothing behind it: a statement without its end would
    # take the next preference into its value
    if raw_value.startswith('"') and _string_end(raw_value, 1, '"') == len(raw_value):
        return _parse_string_literal(raw_value)

    return None


def _parse_string_literal(token: str) -> str:
    if len(token) < 2 or token[0] != '"' or token[-1] != '"':
        raise ValueError("Invalid quoted string")

    body = token[1:-1]
    out: List[str] = []
    i = 0
    while i < len(body):
        ch = body[i]
        if ch != "\\":
            out.append(ch)
            i += 1
            continue

        if i + 1 >= len(body):
            raise ValueError("Dangling escape")

        nxt = body[i + 1]
        if nxt in {'\\', '"', '/'}:
            out.append(nxt)
            i += 2
            continue
        if nxt == "b":
            out.append("\b")
            i += 2
            continue
        if nxt == "f":
            out.append("\f")
            i += 2
            continue
        if nxt == "n":
            out.append("\n")
            i += 2
            continue
        if nxt == "r":
            out.append("\r")
            i += 2
            continue
        if nxt == "t":
            out.append("\t")
            i += 2
            continue
        if nxt == "u":
            code = body[i + 2:i + 6]
            if len(code) != 4 or not all(c in "0123456789abcdefABCDEF" for c in code):
                raise ValueError("Invalid unicode escape")
            out.append(chr(int(code, 16)))
            i += 6
            continue

        out.append(nxt)
        i += 2

    # Two \\u escapes can be one character
    return "".join(out).encode("utf-16-le", "surrogatepass").decode("utf-16-le", "surrogatepass")


def _match_allowlist(pref_key: str) -> Optional[PrefSpec]:
    for spec in ALLOWLIST:
        pattern = spec.key_pattern
        if pattern.endswith("*"):
            if pref_key.startswith(pattern[:-1]):
                return spec
        elif pref_key == pattern:
            return spec
    return None


def _record_statement_warning(
    warning_collector: Optional[Any],
    *,
    source_path: str,
    config_type: str,
    statement: str,
    line_no: int,
) -> None:
    if warning_collector is None:
        return

    statement_type = "unknown"
    type_match = STATEMENT_PREFIX_PATTERN.match(statement)
    if type_match:
        statement_type = type_match.group(1)

    warning_collector.add_warning(
        warning_type="schema_mismatch",
        item_name=f"line_{line_no}",
        severity="warning",
        category="json",
        artifact_type=config_type,
        source_file=source_path,
        item_value=statement_type,
        context_json={"statement": statement[:400]},
    )
