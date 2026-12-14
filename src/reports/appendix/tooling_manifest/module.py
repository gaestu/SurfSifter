"""Appendix Tooling & Dependencies Manifest Module.

Records the tools and dependencies a report was made with, for the
traceability of the report:

- SurfSifter and its version, and the date of the report;
- the external programs the extractions of the evidence started, from the
  tool-call rows of ``process_log`` (tool, version, path, number of calls,
  how the last call ended);
- the SBOM and the license list of the build (``dist/sbom.json``,
  ``dist/THIRD_PARTY_LICENSES.md``), with their SHA-256, when present;
- optionally the vendored files, the direct dependencies, the SBOM
  components and the environment the report was made in.

Everything is read from the evidence database and from the files shipped with
the application (``core.app_paths.app_root``). Nothing is fetched from the
network and no program is started. A part that cannot be read gets a note;
the other parts are still shown.
"""

from __future__ import annotations

import json
import platform
import sqlite3
from importlib import metadata as importlib_metadata
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from jinja2 import FileSystemLoader

from core.app_paths import app_root
from core.app_version import get_app_version
from core.hashing import hash_file
from core.database.helpers.process_log import get_tool_call_rows
from reports.dates import format_datetime
from reports.jinja_environment import report_environment

from ..base import BaseAppendixModule, FilterField, FilterType, ModuleMetadata
from ...paths import get_module_template_dir

try:  # Python 3.11+
    import tomllib as _toml
except ModuleNotFoundError:  # pragma: no cover - Python 3.10
    _toml = None


APP_NAME = "SurfSifter"

DETAIL_SUMMARY = "summary"
DETAIL_TOP_LEVEL = "top_level"
DETAIL_FULL = "full"
DETAIL_LEVELS = (DETAIL_SUMMARY, DETAIL_TOP_LEVEL, DETAIL_FULL)

# Paths below app_root(): the source tree, or the unpacked bundle of a build
SBOM_PATH = "dist/sbom.json"
LICENSES_PATH = "dist/THIRD_PARTY_LICENSES.md"
PYPROJECT_PATH = "pyproject.toml"
VENDOR_PATH = "vendor"

# Rows of SBOM components shown at the "full" level
SBOM_ROW_LIMIT = 200
# Levels of folders below vendor/ that are listed (vendor/ itself is 0)
VENDOR_DEPTH = 2
# File names shown per vendored folder
VENDOR_NAMES_SHOWN = 10


# ---------------------------------------------------------------------------
# External programs (process_log)
# ---------------------------------------------------------------------------


def _tool_record(warnings_json: Any) -> Dict[str, Any]:
    """The tool record of a tool-call row, or {} when it has none."""
    if not warnings_json:
        return {}
    try:
        record = json.loads(warnings_json)
    except (TypeError, ValueError):
        return {}
    return record if isinstance(record, dict) else {}


def _text(value: Any) -> str:
    """A recorded value as text; "" for none."""
    if value is None:
        return ""
    return str(value)


def _call_count(record: Dict[str, Any]) -> int:
    """The number of calls a row stands for.

    A row is one call, except a row that records a number of calls (the icat
    row of Firefox Cache stands for every icat call of the run).
    """
    calls = record.get("calls")
    if isinstance(calls, int) and not isinstance(calls, bool) and calls >= 0:
        return calls
    return 1


def _status_of(row: Dict[str, Any]) -> str:
    """How the call ended: the recorded status, else one from the exit code.

    "" for a call that has not ended (no status, no exit code, no finish).
    """
    status = _text(row.get("status")).strip()
    if status:
        return status
    exit_code = row.get("exit_code")
    if exit_code is None:
        return "error" if row.get("finished_at_utc") else ""
    return "success" if exit_code == 0 else "error"


def collect_external_tools(
    db_conn: sqlite3.Connection,
    evidence_id: int,
    date_format: str = "eu",
) -> List[Dict[str, Any]]:
    """The external programs of an evidence, one entry per tool, version and path.

    A tool upgraded between two runs gives two entries. Each entry has the
    number of calls and how the last call ended (the last row written), and
    the extractors that started the program with their versions
    (``started_by``: the extractor part of ``extractor_name`` and
    ``extractor_version``). For most extractors that version is the
    SurfSifter version of the run, which can differ from the one that makes
    the report; some extractors have a version of their own.

    ``calls_text`` is the number of calls, as "≥ N" when a row has no tool
    record and was never finished: such a row (the icat row of a run that did
    not end) may stand for more calls than it can tell.
    """
    groups: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    started_by: Dict[Tuple[str, str, str], set] = {}
    incomplete: set = set()
    for row in get_tool_call_rows(db_conn, evidence_id):
        record = _tool_record(row.get("warnings_json"))
        tool = _text(record.get("tool")).strip() or _text(row.get("task"))
        version = _text(record.get("version")).strip()
        path = _text(record.get("path")).strip()
        key = (tool, version, path)
        entry = groups.get(key)
        if entry is None:
            entry = {"tool": tool, "version": version, "path": path, "calls": 0}
            groups[key] = entry
            started_by[key] = set()
        entry["calls"] += _call_count(record)
        if not record and not row.get("finished_at_utc"):
            incomplete.add(key)
        extractor = _text(row.get("extractor_name")).rsplit(":", 1)[0].strip()
        extractor_version = _text(row.get("extractor_version")).strip()
        if extractor:
            started_by[key].add(f"{extractor} {extractor_version}".strip())
        # Rows come in the order they were written: the last one wins
        exit_code = row.get("exit_code")
        entry["last_status"] = _status_of(row)
        entry["last_exit_code"] = "" if exit_code is None else str(exit_code)
        entry["last_time"] = format_datetime(
            row.get("finished_at_utc") or row.get("started_at_utc"), date_format
        )
    for key, entry in groups.items():
        entry["calls_text"] = f"≥ {entry['calls']:d}" if key in incomplete else f"{entry['calls']:d}"
        entry["started_by"] = ", ".join(sorted(started_by[key]))
    return [groups[key] for key in sorted(groups, key=lambda k: (k[0].lower(), k[0], k[1], k[2]))]


# ---------------------------------------------------------------------------
# Files shipped with the application
# ---------------------------------------------------------------------------


def manifest_file_entry(root: Optional[Path], relative_path: str) -> Dict[str, Any]:
    """Name, presence, size and SHA-256 of a file below the application root."""
    entry: Dict[str, Any] = {
        "name": relative_path,
        "available": False,
        "size": "",
        "sha256": "",
        "error": "",
    }
    if root is None:
        return entry
    path = root / relative_path
    try:
        if not path.is_file():
            return entry
        entry["size"] = f"{path.stat().st_size:,}"
        entry["sha256"] = hash_file(path, "sha256")
        entry["available"] = True
    except OSError as exc:
        entry["error"] = f"{type(exc).__name__}: {exc}"
    return entry


def _format_constraint(spec: Any) -> str:
    """The version constraint of a Poetry dependency as one line."""
    if isinstance(spec, str):
        return spec
    if isinstance(spec, list):
        return " | ".join(_format_constraint(item) for item in spec)
    if isinstance(spec, dict):
        if "version" in spec:
            text = _text(spec["version"])
        elif "git" in spec:
            text = f"git {_text(spec['git'])}"
            for ref_key in ("rev", "tag", "branch"):
                if spec.get(ref_key):
                    text += f" @ {_text(spec[ref_key])}"
                    break
        elif "path" in spec:
            text = f"path {_text(spec['path'])}"
        elif "url" in spec:
            text = f"url {_text(spec['url'])}"
        else:
            text = ", ".join(f"{key}={_text(spec[key])}" for key in sorted(spec))
        if spec.get("markers"):
            text += f" ; {_text(spec['markers'])}"
        if spec.get("optional"):
            text += " (optional)"
        return text
    return _text(spec)


def _installed_version(name: str) -> str:
    """The installed version of a package, or "" when the environment does not tell it."""
    try:
        return importlib_metadata.version(name)
    except Exception:
        return ""


def read_main_dependencies(pyproject: Path) -> Tuple[List[Dict[str, str]], str]:
    """The main dependencies of ``pyproject.toml`` (``[tool.poetry.dependencies]``).

    The ``python`` entry (the interpreter, not a package) and the groups
    (``[tool.poetry.group.*]``, tools of the development) are left out.

    Returns:
        The dependencies sorted by name, and an error text ("" without one)
    """
    if _toml is None:
        return [], "pyproject.toml cannot be read with this Python version (no tomllib)"
    try:
        with pyproject.open("rb") as handle:
            data = _toml.load(handle)
    except (OSError, ValueError) as exc:
        return [], f"{type(exc).__name__}: {exc}"
    dependencies = data.get("tool", {}).get("poetry", {}).get("dependencies", {})
    if not isinstance(dependencies, dict):
        return [], "pyproject.toml has no [tool.poetry.dependencies] table"
    result = [
        {
            "name": str(name),
            "constraint": _format_constraint(spec),
            "installed": _installed_version(str(name)),
        }
        for name, spec in dependencies.items()
        if str(name).lower() != "python"
    ]
    result.sort(key=lambda item: (item["name"].lower(), item["name"]))
    return result, ""


def _component_licenses(component: Dict[str, Any]) -> str:
    names: List[str] = []
    for item in component.get("licenses") or []:
        if not isinstance(item, dict):
            continue
        if item.get("expression"):
            names.append(_text(item["expression"]))
            continue
        license_info = item.get("license")
        if isinstance(license_info, dict):
            name = license_info.get("id") or license_info.get("name")
            if name:
                names.append(_text(name))
    return ", ".join(names)


def read_sbom_components(
    sbom: Path, limit: int = SBOM_ROW_LIMIT
) -> Tuple[List[Dict[str, str]], int, str]:
    """The components of a CycloneDX SBOM, sorted, at most ``limit``.

    Returns:
        The components shown, the number of components, and an error text
        ("" without one)
    """
    try:
        with sbom.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError) as exc:
        return [], 0, f"{type(exc).__name__}: {exc}"
    components = data.get("components") if isinstance(data, dict) else None
    if not isinstance(components, list):
        return [], 0, "the SBOM has no list of components"
    rows: List[Dict[str, str]] = []
    for component in components:
        if not isinstance(component, dict):
            continue
        name = _text(component.get("name"))
        group = _text(component.get("group"))
        rows.append({
            "name": f"{group}/{name}" if group else name,
            "version": _text(component.get("version")),
            "licenses": _component_licenses(component),
        })
    rows.sort(key=lambda item: (item["name"].lower(), item["name"], item["version"]))
    return rows[:limit], len(rows), ""


def list_vendored(root: Optional[Path]) -> List[Dict[str, Any]]:
    """The folders below ``vendor/`` that hold files, at most VENDOR_DEPTH levels down.

    Only the presence is recorded: the number of files and their names
    (at most VENDOR_NAMES_SHOWN). No file is read.
    """
    if root is None:
        return []
    vendor_dir = root / VENDOR_PATH
    result: List[Dict[str, Any]] = []

    def visit(folder: Path, depth: int) -> None:
        try:
            children = sorted(folder.iterdir(), key=lambda child: child.name)
        except OSError:
            return
        files = [child.name for child in children if child.is_file()]
        if files:
            relative = folder.relative_to(root).as_posix()
            names_text = ", ".join(files[:VENDOR_NAMES_SHOWN])
            more = len(files) - VENDOR_NAMES_SHOWN
            if more > 0:
                names_text += f", … (+{more:d})"
            result.append({
                "folder": relative,
                "count": len(files),
                "names_text": names_text,
            })
        if depth < VENDOR_DEPTH:
            for child in children:
                if child.is_dir() and not child.is_symlink():
                    visit(child, depth + 1)

    if vendor_dir.is_dir():
        visit(vendor_dir, 0)
    return result


def environment_info() -> Dict[str, str]:
    """The operating system and Python the report is made with."""
    return {
        "os": f"{platform.system()} {platform.release()}".strip(),
        "machine": platform.machine(),
        "python": platform.python_version(),
    }


def _app_version() -> str:
    """The version of SurfSifter, or "" when it cannot be told."""
    try:
        return get_app_version()
    except RuntimeError:
        return ""


def _app_root() -> Optional[Path]:
    """The folder of the files shipped with the application, or None."""
    try:
        return app_root()
    except RuntimeError:
        return None


# ---------------------------------------------------------------------------
# Module
# ---------------------------------------------------------------------------


class AppendixToolingManifestModule(BaseAppendixModule):
    """Appendix module recording the tools and dependencies of a report."""

    @property
    def metadata(self) -> ModuleMetadata:
        return ModuleMetadata(
            module_id="appendix_tooling_manifest",
            name="Tooling & Dependencies Manifest",
            description=(
                "SurfSifter version, external programs used on the evidence, "
                "SBOM and license list with hashes"
            ),
            category="Appendix",
            icon="🧰",
        )

    def get_filter_fields(self) -> List[FilterField]:
        return [
            FilterField(
                key="detail_level",
                label="Detail level",
                filter_type=FilterType.DROPDOWN,
                default=DETAIL_SUMMARY,
                options=[
                    (DETAIL_SUMMARY, "Summary"),
                    (DETAIL_TOP_LEVEL, "Top-level dependencies"),
                    (DETAIL_FULL, "Full (SBOM components)"),
                ],
                help_text=(
                    "Summary: version, external programs, SBOM and license hashes. "
                    "Top-level adds the direct dependencies; Full adds the SBOM "
                    f"components (at most {SBOM_ROW_LIMIT:d})."
                ),
            ),
            FilterField(
                key="include_environment",
                label="Include environment",
                filter_type=FilterType.CHECKBOX,
                default=False,
                help_text="Operating system, machine and Python version of this workstation",
            ),
            FilterField(
                key="include_vendored",
                label="Include vendored files",
                filter_type=FilterType.CHECKBOX,
                default=True,
                help_text="Folders of bundled third-party files (vendor/), presence only",
            ),
        ]

    def render(
        self,
        db_conn: sqlite3.Connection,
        evidence_id: int,
        config: Dict[str, Any],
    ) -> str:
        locale = config.get("_locale", "en")
        translations = config.get("_translations", {})
        date_format = config.get("_date_format", "eu")

        detail_level = config.get("detail_level") or DETAIL_SUMMARY
        if detail_level not in DETAIL_LEVELS:
            detail_level = DETAIL_SUMMARY
        include_environment = bool(config.get("include_environment", False))
        include_vendored = config.get("include_vendored")
        include_vendored = True if include_vendored is None else bool(include_vendored)

        root = _app_root()

        tools: List[Dict[str, Any]] = []
        tools_error = ""
        try:
            tools = collect_external_tools(db_conn, evidence_id, date_format)
        except sqlite3.Error as exc:
            tools_error = f"{type(exc).__name__}: {exc}"

        manifests = [
            manifest_file_entry(root, SBOM_PATH),
            manifest_file_entry(root, LICENSES_PATH),
        ]
        sbom_available = manifests[0]["available"]

        dependencies: List[Dict[str, str]] = []
        dependencies_error = ""
        if detail_level in (DETAIL_TOP_LEVEL, DETAIL_FULL):
            if root is None:
                dependencies_error = "the folder of the application files is not known"
            else:
                dependencies, dependencies_error = read_main_dependencies(root / PYPROJECT_PATH)

        sbom_components: List[Dict[str, str]] = []
        sbom_total = 0
        sbom_error = ""
        if detail_level == DETAIL_FULL and sbom_available and root is not None:
            sbom_components, sbom_total, sbom_error = read_sbom_components(root / SBOM_PATH)

        template_dir = get_module_template_dir(__file__)
        env = report_environment(FileSystemLoader(template_dir))
        template = env.get_template("template.html")

        return template.render(
            app_name=APP_NAME,
            app_version=_app_version(),
            report_date=config.get("_report_date") or "",
            tools=tools,
            tools_error=tools_error,
            manifests=manifests,
            detail_level=detail_level,
            show_dependencies=detail_level in (DETAIL_TOP_LEVEL, DETAIL_FULL),
            dependencies=dependencies,
            dependencies_error=dependencies_error,
            show_sbom=detail_level == DETAIL_FULL,
            sbom_available=sbom_available,
            sbom_components=sbom_components,
            sbom_total=sbom_total,
            sbom_error=sbom_error,
            vendored=list_vendored(root) if include_vendored else None,
            environment=environment_info() if include_environment else None,
            t=translations,
            locale=locale,
        )
