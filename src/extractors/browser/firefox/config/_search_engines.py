"""Search engines of a Firefox profile: ``search.json.mozlz4`` (#8).

The file holds the engines of the profile (``engines``) and which one is the
default (``metaData``). Written after Mozilla's source code, Firefox 52 to 159
(``nsSearchService.js``, ``SearchSettings.sys.mjs``, ``SearchEngine.sys.mjs``),
and checked on a file of Firefox 159.

The times in the file are not read: an update of Firefox rewrites them.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from typing import Any, Dict, Iterator, List, Optional, Tuple

from extractors._shared.unread_json import entries_within, json_type, object_at
from extractors._shared.unread_parts import PartNotRead, TextLimit, UnreadParts, row_not_read, value_not_read

from .._parsers import decompressed_limit, load_mozlz4_json

# The parts of the file, for what of it could not be read
_PART_ENGINES = "search engines"
_PART_ADDRESSES = "search addresses"
_PART_DEFAULT = "default engine"
_PART_PRIVATE = "default engine of private windows"

# What a row counts of the ``TextLimit`` beside its texts: the JSON text of an
# engine can have two characters, its row takes over a thousand bytes
_ROW_SIZE = 1000
# What each engine, address and parameter that is read counts
_ENTRY_SIZE = 100

KEY_DEFAULT = "search_default_engine"
KEY_PRIVATE_DEFAULT = "search_default_engine_private"
KEY_ADDED = "search_engine_added"

# An engine that comes with the browser has one of these (by age of the file)
_SUPPLIED_FLAGS = ("_isConfigEngine", "_isAppProvided", "_isBuiltin")
# Before these flags its load path told it, for the engines of a language pack too
_SUPPLIED_LOAD_PATH = re.compile(r"^(?:jar:)?\[(?:app|distribution)\]|\]/(?:extensions/)?langpack", re.IGNORECASE)
_SUPPLIED_EXTENSION_ID = "@search.mozilla.org"
_WEBSITE_LOAD_PATH = re.compile(r"^\[(?:https?|ftp)\]([^/]*)", re.IGNORECASE)

# Up to this version the file names the default by the name of the engine,
# later by its id. A later file can still have the old names beside the ids.
_LAST_VERSION_WITH_NAMES = 6
# Up to this version ``searchDefault`` is the browser's own default. Firefox 78
# (version 5) and later work it out anew and leave the old value in the file
_LAST_VERSION_WITH_SEARCH_DEFAULT = 4

# The verification hash of Firefox has the name of the application in it. Only
# that of Firefox itself is known
_HASHED_AS_FIREFOX = ("firefox", "firefox_esr", "firefox_developer")
_HASH_TEXT = (
    "By modifying this file, I agree that I am doing so only within Firefox itself, using official, "
    "user-driven search engine selection processes, and in a way which does not circumvent user consent. "
    "I acknowledge that any attempt to change this file from outside of Firefox is a malicious act, and "
    "will be responded to accordingly."
)


def verification_hash(profile_folder: str, value: str) -> str:
    """The hash Firefox writes beside a default engine (``getVerificationHash``)."""
    data = (profile_folder + value + _HASH_TEXT).encode("utf-8", errors="replace")
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def parse_search_engines(
    content: bytes,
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
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Read the default engine and the added engines of a ``search.json.mozlz4``.

    What cannot be read is added to ``unread`` (#233); without it the first
    such thing raises ``PartNotRead``.

    Returns:
        Rows of ``browser_config``: the default engine, the one for private
        windows if the file has one, and each engine that does not come with
        the browser

    Raises:
        ValueError: If the file cannot be read as a list of search engines
    """
    data = _load(content)
    engines = _engines(data["engines"], unread, len(content))
    version = data.get("version")
    if version is not None and not _is_number(version):
        value_not_read(PartNotRead(f"version is {json_type(version)}, not a number"), _PART_DEFAULT, unread)
    folder = source_path.replace("\\", "/").rstrip("/").rpartition("/")[0].rpartition("/")[2]

    found: List[Row] = []
    # A default that cannot be read gives no row: one would say that none is set
    for part, default_engine in ((_PART_DEFAULT, _default_engine), (_PART_PRIVATE, _private_default_engine)):
        try:
            row = default_engine(version, object_at(data, "metaData"), engines, browser, folder)
        except PartNotRead as error:
            if unread is None:
                raise
            unread.add(part, error)
            continue
        if row is not None:
            found.append(row)

    limit = TextLimit(len(content))
    for engine in engines:
        origin = _added_by(engine)
        if origin is None:
            continue
        row = (KEY_ADDED, _text(engine.get("_name")), _added_note(engine, origin))
        try:
            limit.take_size(_ROW_SIZE + sum(map(len, filter(None, row))))
        except ValueError as error:
            row_not_read(error, _PART_ENGINES, unread, "engine(s)")
            continue
        found.append(row)

    return [
        {
            "run_id": run_id,
            "browser": browser,
            "profile": profile,
            "config_type": config_type,
            "config_key": key,
            "config_value": value,
            "value_count": 1,
            "source_path": source_path,
            "partition_index": partition_index,
            "fs_type": fs_type,
            "logical_path": logical_path or source_path,
            "forensic_path": forensic_path,
            "notes": note,
        }
        for key, value, note in found
    ]


def _load(content: bytes) -> Dict[str, Any]:
    data = load_mozlz4_json(content, errors="replace", limit=decompressed_limit(len(content)))
    if not isinstance(data, dict) or not isinstance(data.get("engines"), list):
        raise ValueError("the file is no JSON object with a list of search engines (engines)")
    return data


def _engines(entries: List[Any], unread: Optional[UnreadParts], file_size: int) -> List[dict]:
    """The engines of the list; what is none, and each value of an engine that
    is of another type than Firefox writes, is counted."""
    engines = []
    # Two limits, and a third one for the rows: a list full of entries that
    # give nothing costs no other part of the file
    limit, value_limit = TextLimit(file_size), TextLimit(file_size)
    for _, entry in entries_within(entries, limit, _ENTRY_SIZE, part=_PART_ENGINES, unread=unread):
        if not isinstance(entry, dict):
            row_not_read(
                PartNotRead(f"the engine is {json_type(entry)}, not an object"), _PART_ENGINES, unread, "engine(s)",
            )
            continue
        engines.append(entry)
        # One at a time: an engine can be made to have millions
        for error in _wrong_types(entry, value_limit, unread):
            value_not_read(error, _PART_ENGINES, unread, "engine(s)")
    return engines


# Type -> how an error calls it
_TYPE_NAMES = {str: "a text", dict: "an object", list: "a list", bool: "true or false"}
_ENGINE_TYPES = {
    **dict.fromkeys(("id", "_name", "_loadPath", "_extensionID", "extensionID"), str),
    **dict.fromkeys(_SUPPLIED_FLAGS, bool),
    "_metaData": dict,
    "_urls": list,
}
_META_TYPES = {"alias": str, "hidden": bool, "user-installed": bool}
_URL_TYPES = {"template": str, "type": str, "method": str, "params": list}
_PARAM_TYPES = {"name": str, "value": str}


def _wrong_types(engine: dict, limit: TextLimit, unread: Optional[UnreadParts]) -> Iterator[PartNotRead]:
    """The values that are read of an engine and are of another type."""
    def entries(found: Any) -> Iterator[Any]:
        for _, entry in entries_within(_list(found), limit, _ENTRY_SIZE, part=_PART_ADDRESSES, unread=unread):
            yield entry

    yield from _wrong_values(engine, _ENGINE_TYPES, "")
    yield from _wrong_values(_dict(engine.get("_metaData")), _META_TYPES, "_metaData.")
    for url in entries(engine.get("_urls")):
        yield from _wrong_entry(url, _URL_TYPES, "_urls")
        for param in entries(_dict(url).get("params")):
            yield from _wrong_entry(param, _PARAM_TYPES, "params")


def _wrong_entry(entry: Any, types: Dict[str, type], name: str) -> Iterator[PartNotRead]:
    if isinstance(entry, dict):
        yield from _wrong_values(entry, types, f"{name}.")
    else:
        yield PartNotRead(f"an entry of {name} is {json_type(entry)}, not an object")


def _wrong_values(data: dict, types: Dict[str, type], prefix: str) -> Iterator[PartNotRead]:
    for key, type_ in types.items():
        value = data.get(key)
        if value is not None and not isinstance(value, type_):
            yield PartNotRead(f"{prefix}{key} is {json_type(value)}, not {_TYPE_NAMES[type_]}")


def _meta_text(meta: dict, key: str) -> Optional[str]:
    """A text of ``metaData``; ``PartNotRead`` when it is something else."""
    value = meta.get(key)
    if value is not None and not isinstance(value, str):
        raise PartNotRead(f"metaData.{key} is {json_type(value)}, not a text")
    return _text(value)


# ----------------------------------------------------------------- the default
Row = Tuple[str, Optional[str], str]


def _default_engine(version: Any, meta: dict, engines: List[dict], browser: str, folder: str) -> Row:
    key = _default_key(version, meta, "defaultEngineId", "current")
    wanted = _meta_text(meta, key)
    if wanted:
        value, notes = _named_engine(key, wanted, meta, engines, browser, folder)
        return KEY_DEFAULT, value, "; ".join(notes)

    notes = ["no engine other than the browser's own default is set"]
    own = _meta_text(meta, "appDefaultEngineId")
    if not own and _is_number(version) and version <= _LAST_VERSION_WITH_SEARCH_DEFAULT:
        own = _meta_text(meta, "searchDefault")
    if not own:
        return KEY_DEFAULT, None, "; ".join([*notes, "the file does not name the browser's own default"])
    engine = _find_engine(own, engines)
    return KEY_DEFAULT, _name_of(engine) or own, "; ".join(notes)


def _private_default_engine(version: Any, meta: dict, engines: List[dict], browser: str, folder: str) -> Optional[Row]:
    key = _default_key(version, meta, "privateDefaultEngineId", "private")
    wanted = _meta_text(meta, key)
    if not wanted:
        return None
    value, notes = _named_engine(key, wanted, meta, engines, browser, folder)
    notes.insert(0, "used only while a separate engine for private windows is switched on, "
                    "and the browser can fill it in by itself then")
    return KEY_PRIVATE_DEFAULT, value, "; ".join(notes)


def _default_key(version: Any, meta: dict, id_key: str, name_key: str) -> str:
    if _is_number(version):
        return name_key if version <= _LAST_VERSION_WITH_NAMES else id_key
    return id_key if id_key in meta else name_key


def _named_engine(
    key: str, wanted: str, meta: dict, engines: List[dict], browser: str, folder: str
) -> Tuple[str, List[str]]:
    """The name of the engine that ``meta[key]`` names, and what there is to say about it."""
    engine = _find_engine(wanted, engines)
    if engine is None:
        return wanted, ["the file has no engine with this name or id"]
    origin = _added_by(engine)
    if origin is None:
        return _name_of(engine) or wanted, ["an engine that comes with the browser"]
    notes = [f"an added engine, see {KEY_ADDED}"]
    hash_key = "hash" if key == "current" else f"{key}Hash"
    # Firefox takes an engine it offers itself whatever the hash is, also one the user installed
    if browser in _HASHED_AS_FIREFOX and not _is_offered(engine) and meta.get(hash_key) != verification_hash(folder, wanted):
        notes.append(
            "its verification hash does not match, so Firefox does not use it as the default: "
            "the file was changed by another program, or the profile folder had another name"
        )
    return _name_of(engine) or wanted, notes


def _find_engine(wanted: str, engines: List[dict]) -> Optional[dict]:
    for key in ("id", "_name"):
        for engine in engines:
            if _text(engine.get(key)) == wanted:
                return engine
    return None


def _name_of(engine: Optional[dict]) -> Optional[str]:
    return _text(engine.get("_name")) if engine else None


# ----------------------------------------------------------- the added engines
def _is_offered(engine: dict) -> bool:
    return any(engine.get(flag) is True for flag in _SUPPLIED_FLAGS)


def _added_by(engine: dict) -> Optional[str]:
    """Who added an engine; None for an engine that comes with the browser."""
    if _is_offered(engine):
        if _dict(engine.get("_metaData")).get("user-installed") is True:
            return "the user, from the engines the browser offers"
        return None

    load_path = _text(engine.get("_loadPath")) or ""
    lower = load_path.lower()
    extension = _text(engine.get("_extensionID")) or _text(engine.get("extensionID")) or ""
    # An ID follows a ":", which the name of a website's engine cannot have here
    if lower.startswith("[policy]") or lower.endswith(":set-via-policy") or extension == "set-via-policy":
        return "an enterprise policy"
    if lower.endswith(":set-via-user") or extension == "set-via-user":
        return "the user"
    if lower.startswith("[user]"):
        # Firefox turns an engine in use that it no longer offers into one of the user
        return "the user, or by Firefox in place of an engine it no longer offers"
    if _SUPPLIED_LOAD_PATH.search(load_path) or extension.endswith(_SUPPLIED_EXTENSION_ID):
        return None
    if extension:
        return f"the add-on {_quoted(extension)}"
    if lower.startswith(("[addon]", "[other]addenginewithdetails", "[profile]/extensions/", "jar:[profile]/extensions/")):
        return "an add-on"
    website = _WEBSITE_LOAD_PATH.match(load_path)
    if website:
        return f"the search description of the website {_quoted(website.group(1))}"
    return "not known"


def _added_note(engine: dict, origin: str) -> str:
    notes = []
    address, method = _search_address(engine)
    if address:
        notes.append(f"search_url={_quoted(address)}")
    if method and method.upper() != "GET":
        notes.append(f"method={_quoted(method)}")
    notes.append(f"added by {origin}")
    if _dict(engine.get("_metaData")).get("hidden") is True:
        notes.append("removed or hidden in the browser")
    keyword = _text(_dict(engine.get("_metaData")).get("alias"))
    if keyword:
        notes.append(f"keyword={_quoted(keyword)}")
    load_path = _text(engine.get("_loadPath"))
    if load_path:
        notes.append(f"load_path={_quoted(load_path)}")
    return "; ".join(notes)


def _search_address(engine: dict) -> Tuple[Optional[str], Optional[str]]:
    """The address a search goes to, with its parameters, and the method.

    The parameters of a POST are sent in the body; they are shown in the
    address too, so that the place of the search terms can be seen.
    """
    for url in _list(engine.get("_urls")):
        # An address without a type is the one of the results page
        if not isinstance(url, dict) or url.get("type", "text/html") != "text/html":
            continue
        address = _text(url.get("template"))
        if not address:
            continue
        pairs = [
            f"{_text(param['name'])}={_text(param['value'])}"
            for param in _list(url.get("params"))
            if isinstance(param, dict) and isinstance(param.get("name"), str) and isinstance(param.get("value"), str)
        ]
        if pairs:
            address += ("&" if "?" in address else "?") + "&".join(pairs)
        return address, _text(url.get("method"))
    return None, None


# ------------------------------------------------------------------ the values
def _is_number(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _list(value: Any) -> list:
    return value if isinstance(value, list) else []


def _text(value: Any) -> Optional[str]:
    """A JSON string that SQLite can store: half a surrogate pair is replaced."""
    if not isinstance(value, str):
        return None
    return value.encode("utf-8", errors="replace").decode("utf-8")


def _quoted(value: str) -> str:
    """A text of the file in quotes, so that it cannot pass for another part of the note."""
    return json.dumps(value, ensure_ascii=False)
