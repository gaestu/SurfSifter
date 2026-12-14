"""Tests for the Tooling & Dependencies Manifest appendix module (issue #2)."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Generator

import pytest

from core.database.connection import migrate
from core.database.helpers.process_log import insert_process_log
from core.database.manager import EVIDENCE_MIGRATIONS_DIR, _ensure_process_log_status_column
from extractors._shared.tool_calls import ToolCallLog
from reports.appendix import AppendixToolingManifestModule, get_registry
from reports.appendix.base import FilterType
from reports.appendix.tooling_manifest import module as manifest_module
from reports.locales import get_translations


@pytest.fixture
def module() -> AppendixToolingManifestModule:
    return AppendixToolingManifestModule()


@pytest.fixture
def evidence_db() -> Generator[sqlite3.Connection, None, None]:
    """An evidence database with the full schema and no rows."""
    conn = sqlite3.connect(":memory:")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    _ensure_process_log_status_column(conn)
    yield conn
    conn.close()


@pytest.fixture
def app_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty application root the module reads its files from."""
    root = tmp_path / "app_root"
    root.mkdir()
    monkeypatch.setattr(manifest_module, "app_root", lambda: root)
    return root


def _tool_call_log(conn: sqlite3.Connection, extractor: str, run_id: str, evidence_id: int = 1):
    return ToolCallLog(
        lambda: (conn, False),
        evidence_id=evidence_id,
        run_id=run_id,
        extractor_name=extractor,
        extractor_version="1.0",
        run_dir="/case/runs/x",
    )


def _call(conn, extractor, tool, version, path, *, exit_code=0, status=None, run_id="r1", evidence_id=1):
    log = _tool_call_log(conn, extractor, run_id, evidence_id)
    call = log.start(tool, [path or tool, "-x"], path=path, version=version)
    if exit_code is not False:
        call.finish(exit_code=exit_code, stderr="", status=status)
    return call


def _write_pyproject(root: Path) -> None:
    (root / "pyproject.toml").write_text(
        """
[tool.poetry]
name = "surfsifter"
version = "v9.9.9-test"

[tool.poetry.dependencies]
python = ">=3.10,<3.14"
Jinja2 = "^3.1.2"
zz-local = { path = "../zz" }
ccl-chromium-reader = { git = "https://example.invalid/ccl.git", rev = "abc123" }
pillow-heif = ">=0.21.0,<0.22.0"

[tool.poetry.group.dev.dependencies]
pytest = "^7.4.4"
""",
        encoding="utf-8",
    )


def _write_sbom(root: Path, count: int) -> Path:
    dist = root / "dist"
    dist.mkdir(exist_ok=True)
    components = [
        {
            "type": "library",
            "name": f"pkg{index:04d}",
            "version": f"1.{index}",
            "licenses": [{"license": {"id": "MIT"}}],
        }
        for index in range(count)
    ]
    components.append({
        "type": "library", "name": "Aaa", "group": "org", "version": "2",
        "licenses": [{"expression": "Apache-2.0 OR MIT"}],
    })
    path = dist / "sbom.json"
    path.write_text(json.dumps({"bomFormat": "CycloneDX", "components": components}), encoding="utf-8")
    return path


def _render(module, conn, evidence_id=1, **config):
    config.setdefault("_translations", get_translations(config.get("_locale", "en")))
    return module.render(conn, evidence_id, config)


# ── Metadata and registry ─────────────────────────────────────────────


class TestMetadata:
    def test_module_id_name_category(self, module):
        assert module.metadata.module_id == "appendix_tooling_manifest"
        assert module.metadata.name == "Tooling & Dependencies Manifest"
        assert module.metadata.category == "Appendix"

    def test_found_by_the_appendix_registry(self):
        assert "appendix_tooling_manifest" in get_registry().get_all_module_ids()

    def test_filter_fields_and_defaults(self, module):
        fields = {field.key: field for field in module.get_filter_fields()}
        assert fields["detail_level"].filter_type == FilterType.DROPDOWN
        assert [value for value, _ in fields["detail_level"].options] == ["summary", "top_level", "full"]
        assert fields["include_environment"].filter_type == FilterType.CHECKBOX
        assert fields["include_vendored"].filter_type == FilterType.CHECKBOX
        assert module.get_default_config() == {
            "detail_level": "summary",
            "include_environment": False,
            "include_vendored": True,
        }


# ── External programs ─────────────────────────────────────────────────


class TestExternalTools:
    def test_tool_calls_grouped_by_tool_version_and_path(self, evidence_db):
        _call(evidence_db, "file_list", "fls", "4.12.1", "/usr/bin/fls")
        _call(evidence_db, "file_list", "fls", "4.12.1", "/usr/bin/fls", exit_code=1)
        _call(evidence_db, "bulk_extractor", "bulk_extractor", "2.1.1", "/opt/be/bulk_extractor")

        tools = manifest_module.collect_external_tools(evidence_db, 1)

        assert [(t["tool"], t["version"], t["path"], t["calls"]) for t in tools] == [
            ("bulk_extractor", "2.1.1", "/opt/be/bulk_extractor", 1),
            ("fls", "4.12.1", "/usr/bin/fls", 2),
        ]
        fls = tools[1]
        assert fls["last_status"] == "error"
        assert fls["last_exit_code"] == "1"
        assert fls["last_time"]

    def test_a_tool_upgraded_between_runs_shows_twice(self, evidence_db):
        _call(evidence_db, "file_list", "fls", "4.11.0", "/usr/bin/fls", run_id="r1")
        _call(evidence_db, "file_list", "fls", "4.12.1", "/usr/bin/fls", run_id="r2")

        tools = manifest_module.collect_external_tools(evidence_db, 1)

        assert [(t["tool"], t["version"]) for t in tools] == [("fls", "4.11.0"), ("fls", "4.12.1")]

    def test_the_last_row_written_gives_the_last_status(self, evidence_db):
        _call(evidence_db, "scalpel", "scalpel", "2.0", "/usr/bin/scalpel", exit_code=1)
        _call(evidence_db, "scalpel", "scalpel", "2.0", "/usr/bin/scalpel", exit_code=-15, status="cancelled")

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)

        assert tool["last_status"] == "cancelled"
        assert tool["last_exit_code"] == "-15"

    def test_a_call_that_never_ended_is_not_finished(self, evidence_db):
        _call(evidence_db, "foremost", "foremost", "1.5.7", "/usr/bin/foremost", exit_code=False)

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)

        assert tool["last_status"] == ""
        assert tool["last_exit_code"] == ""
        assert tool["version"] == "1.5.7"

    def test_an_icat_row_never_finished_counts_at_least_one_call(self, evidence_db):
        # Firefox Cache writes the tool record of its icat row only at the end
        insert_process_log(evidence_db, 1, "icat", "/usr/bin/icat -o 2048 image.E01",
                           extractor_name="firefox_cache:icat", extractor_version="v0.5.0-beta")

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)

        assert (tool["calls_text"], tool["last_status"]) == ("≥ 1", "")

    def test_the_extractors_that_started_the_program_are_named(self, evidence_db, module, app_files, monkeypatch):
        monkeypatch.setattr(manifest_module, "get_app_version", lambda: "v9.0.0")
        for extractor, version in (("file_list", "v0.5.0-beta"), ("foremost_carver", "1.6.0"),
                                   ("file_list", "v0.4.0-beta"), ("file_list", "v0.5.0-beta")):
            log = ToolCallLog(lambda: (evidence_db, False), evidence_id=1, run_id="r",
                              extractor_name=extractor, extractor_version=version, run_dir=None)
            log.start("fls", ["fls"], path="/usr/bin/fls", version="4.12.1").finish(exit_code=0, stderr="")

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)
        assert tool["started_by"] == "file_list v0.4.0-beta, file_list v0.5.0-beta, foremost_carver 1.6.0"
        assert tool["calls_text"] == "4"

        html = _render(module, evidence_db)
        assert "Version that made this report" in html
        assert "v9.0.0" in html
        assert "Started by (extractor, version)" in html
        assert "file_list v0.4.0-beta, file_list v0.5.0-beta, foremost_carver 1.6.0" in html
        assert "Last run (UTC)" in html
        assert "which can differ from the version that made this report" in html

    def test_the_icat_row_counts_its_calls(self, evidence_db):
        insert_process_log(
            evidence_db, 1, "icat", "/usr/bin/icat -o 2048 image.E01",
            started_at="2026-01-02T10:00:00+00:00",
            finished_at="2026-01-02T10:05:00+00:00",
            exit_code=0,
            extractor_name="firefox_cache:icat",
            metadata=json.dumps({"tool": "icat", "path": "/usr/bin/icat", "version": "4.12.1", "calls": 1234}),
        )

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1, "eu")

        assert (tool["tool"], tool["calls_text"], tool["last_status"]) == ("icat", "1234", "success")
        assert tool["last_time"] == "02.01.2026 10:05:00"

    def test_rows_that_are_no_tool_calls_are_left_out(self, evidence_db):
        insert_process_log(evidence_db, 1, "extract:chromium_history", "run", exit_code=0,
                           extractor_name="chromium_history")
        insert_process_log(evidence_db, 1, "chromium_history:ingest", "ingest", exit_code=0,
                           extractor_name="chromium_history:ingest")
        insert_process_log(evidence_db, 1, "swiftbeaver", "swiftbeaver ingestion", exit_code=0,
                           extractor_name="swiftbeaver:ingest_summary")
        # Another evidence
        _call(evidence_db, "file_list", "fls", "4.12.1", "/usr/bin/fls", evidence_id=2)

        assert manifest_module.collect_external_tools(evidence_db, 1) == []

    def test_a_row_without_tool_record_shows_unknown_version_and_path(self, evidence_db, module, app_files):
        insert_process_log(evidence_db, 1, "ewfmount", "ewfmount image.E01 /mnt/x", exit_code=0,
                           extractor_name="foremost_carver:ewfmount")

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)
        assert (tool["tool"], tool["version"], tool["path"]) == ("ewfmount", "", "")

        html = _render(module, evidence_db)
        assert "ewfmount" in html
        assert "unknown" in html

    def test_the_legacy_swiftbeaver_call_row_is_listed(self, evidence_db):
        # The row an ingestion writes for SwiftBeaver output made before #126
        insert_process_log(evidence_db, 1, "swiftbeaver", "swiftbeaver -i image.E01 -o out",
                           started_at="2026-01-02T10:00:00+00:00",
                           finished_at="2026-01-02T10:30:00+00:00",
                           exit_code=0, extractor_name="swiftbeaver:tool")

        (tool,) = manifest_module.collect_external_tools(evidence_db, 1)

        assert (tool["tool"], tool["version"], tool["path"], tool["calls_text"]) == ("swiftbeaver", "", "", "1")
        assert tool["last_status"] == "success"

    def test_no_tool_calls_says_so(self, evidence_db, module, app_files):
        html = _render(module, evidence_db)
        assert "No external tools recorded." in html

    def test_a_missing_process_log_gives_a_note_and_the_rest_is_shown(self, module, app_files):
        conn = sqlite3.connect(":memory:")
        try:
            html = _render(module, conn)
        finally:
            conn.close()
        assert "The calls of external programs could not be read:" in html
        assert "no such table: process_log" in html
        assert "Dependency manifests" in html


# ── Application files ─────────────────────────────────────────────────


class TestManifests:
    def test_sbom_and_licenses_with_size_and_sha256(self, evidence_db, module, app_files):
        sbom = _write_sbom(app_files, 3)
        licenses = app_files / "dist" / "THIRD_PARTY_LICENSES.md"
        licenses.write_text("| Name | License |\n", encoding="utf-8")

        html = _render(module, evidence_db)

        assert hashlib.sha256(sbom.read_bytes()).hexdigest() in html
        assert hashlib.sha256(licenses.read_bytes()).hexdigest() in html
        assert f"{sbom.stat().st_size:,}" in html
        assert "not available" not in html

    def test_missing_files_are_not_available_without_failing(self, evidence_db, module, app_files):
        html = _render(module, evidence_db, detail_level="full")

        assert html.count(">not available<") == 2
        assert "dist/sbom.json" in html
        assert "dist/THIRD_PARTY_LICENSES.md" in html
        assert "A file that is not available is not part of this installation." in html
        assert "No SBOM file is available; no components can be listed." in html

    def test_application_name_version_and_report_date(self, evidence_db, module, app_files, monkeypatch):
        monkeypatch.setattr(manifest_module, "get_app_version", lambda: "v1.2.3-test")

        html = _render(module, evidence_db, _report_date="11.12.2026")

        assert "SurfSifter" in html
        assert "v1.2.3-test" in html
        assert "Report date" in html
        assert "11.12.2026" in html

    def test_no_report_date_no_row(self, evidence_db, module, app_files):
        assert "Report date" not in _render(module, evidence_db)

    def test_an_unknown_application_root_still_renders(self, evidence_db, module, monkeypatch):
        def no_root():
            raise RuntimeError("no bundle folder")

        def no_version():
            raise RuntimeError("no bundle folder")

        monkeypatch.setattr(manifest_module, "app_root", no_root)
        monkeypatch.setattr(manifest_module, "get_app_version", no_version)
        html = _render(module, evidence_db, detail_level="full", include_vendored=True)

        assert html.count(">not available<") == 2
        assert "The dependencies could not be read:" in html
        assert "No vendored files present." in html


# ── Detail levels ─────────────────────────────────────────────────────


class TestDetailLevels:
    def test_summary_lists_neither_dependencies_nor_components(self, evidence_db, module, app_files):
        _write_pyproject(app_files)
        _write_sbom(app_files, 2)

        html = _render(module, evidence_db)

        assert "Direct dependencies" not in html
        assert "SBOM components" not in html

    def test_top_level_lists_the_main_dependencies_only(self, evidence_db, module, app_files):
        _write_pyproject(app_files)

        html = _render(module, evidence_db, detail_level="top_level")

        assert "Direct dependencies" in html
        assert "Jinja2" in html and "^3.1.2" in html
        assert "git https://example.invalid/ccl.git @ abc123" in html
        assert "path ../zz" in html
        assert "pytest" not in html
        assert "&gt;=3.10" not in html
        assert "SBOM components" not in html

    def test_main_dependencies_sorted_with_installed_version(self, app_files):
        _write_pyproject(app_files)

        deps, error = manifest_module.read_main_dependencies(app_files / "pyproject.toml")

        assert error == ""
        assert [dep["name"] for dep in deps] == ["ccl-chromium-reader", "Jinja2", "pillow-heif", "zz-local"]
        jinja = next(dep for dep in deps if dep["name"] == "Jinja2")
        assert jinja["installed"]  # Jinja2 is installed in the test environment
        local = next(dep for dep in deps if dep["name"] == "zz-local")
        assert local["installed"] == ""

    def test_an_unreadable_pyproject_gives_a_note(self, evidence_db, module, app_files):
        (app_files / "pyproject.toml").write_text("[tool.poetry\n", encoding="utf-8")

        html = _render(module, evidence_db, detail_level="top_level")

        assert "The dependencies could not be read:" in html

    def test_full_lists_sbom_components_sorted_and_capped(self, evidence_db, module, app_files):
        _write_pyproject(app_files)
        _write_sbom(app_files, manifest_module.SBOM_ROW_LIMIT + 5)

        components, total, error = manifest_module.read_sbom_components(app_files / "dist" / "sbom.json")
        assert error == ""
        assert total == manifest_module.SBOM_ROW_LIMIT + 6
        assert len(components) == manifest_module.SBOM_ROW_LIMIT
        assert components[0] == {"name": "org/Aaa", "version": "2", "licenses": "Apache-2.0 OR MIT"}

        html = _render(module, evidence_db, detail_level="full")
        assert "Direct dependencies" in html
        assert "SBOM components" in html
        assert f"Components shown: {manifest_module.SBOM_ROW_LIMIT} / {total}." in html
        assert "pkg0000" in html
        assert "pkg0204" not in html

    def test_an_unreadable_sbom_gives_a_note(self, evidence_db, module, app_files):
        (app_files / "dist").mkdir()
        (app_files / "dist" / "sbom.json").write_text("{not json", encoding="utf-8")

        html = _render(module, evidence_db, detail_level="full")

        assert "The SBOM file could not be read:" in html

    def test_an_unknown_detail_level_is_summary(self, evidence_db, module, app_files):
        _write_pyproject(app_files)
        html = _render(module, evidence_db, detail_level="everything")
        assert "Direct dependencies" not in html


# ── Options ───────────────────────────────────────────────────────────


class TestOptions:
    def test_vendored_folders_with_files_are_listed(self, evidence_db, module, app_files):
        sleuthkit = app_files / "vendor" / "sleuthkit"
        (sleuthkit / "win64").mkdir(parents=True)
        (sleuthkit / "linux-x86_64").mkdir()
        (sleuthkit / "NOTICE.txt").write_text("n", encoding="utf-8")
        for index in range(12):
            (sleuthkit / "win64" / f"lib{index:02d}.dll").write_bytes(b"x")
        deep = sleuthkit / "win64" / "a" / "b"
        deep.mkdir(parents=True)
        (deep / "deep.txt").write_text("d", encoding="utf-8")

        vendored = manifest_module.list_vendored(app_files)

        assert [(item["folder"], item["count"]) for item in vendored] == [
            ("vendor/sleuthkit", 1),
            ("vendor/sleuthkit/win64", 12),
        ]
        assert vendored[1]["names_text"].endswith("lib09.dll, … (+2)")

        html = _render(module, evidence_db)
        assert "Vendored files" in html
        assert "vendor/sleuthkit/win64" in html

    def test_vendored_files_can_be_left_out(self, evidence_db, module, app_files):
        (app_files / "vendor").mkdir()
        (app_files / "vendor" / "README.md").write_text("r", encoding="utf-8")

        assert "Vendored files" not in _render(module, evidence_db, include_vendored=False)
        assert "Vendored files" in _render(module, evidence_db)

    def test_environment_only_when_chosen(self, evidence_db, module, app_files, monkeypatch):
        monkeypatch.setattr(manifest_module.platform, "python_version", lambda: "3.99.1")

        assert "Operating system" not in _render(module, evidence_db)
        html = _render(module, evidence_db, include_environment=True)
        assert "Operating system" in html
        assert "3.99.1" in html


# ── Text ──────────────────────────────────────────────────────────────


class TestText:
    def test_german_labels(self, evidence_db, module, app_files):
        html = _render(module, evidence_db, _locale="de", detail_level="full", include_environment=True)

        assert "Externe Programme" in html
        assert "Keine externen Programme protokolliert." in html
        assert "Abhängigkeitsverzeichnisse" in html
        assert "nicht vorhanden" in html
        assert "Betriebssystem" in html

    def test_recorded_values_are_escaped_and_show_marks(self, evidence_db, module, app_files):
        _call(evidence_db, "file_list", "fls", "<b>4.12</b>", "/opt/‮slf/fls")

        html = _render(module, evidence_db)

        assert "<b>4.12</b>" not in html
        assert "&lt;b&gt;4.12&lt;/b&gt;" in html
        assert "‮" not in html
        assert "⟦U+202E⟧" in html

    def test_the_same_data_gives_the_same_text(self, evidence_db, module, app_files):
        _write_pyproject(app_files)
        _write_sbom(app_files, 4)
        _call(evidence_db, "file_list", "fls", "4.12.1", "/usr/bin/fls")

        first = _render(module, evidence_db, detail_level="full")
        second = _render(module, evidence_db, detail_level="full")

        assert first == second


# ── Generator ─────────────────────────────────────────────────────────


class TestGeneratorPassesReportDate:
    def test_appendix_modules_get_the_report_date(self, monkeypatch):
        from reports import generator as generator_module
        from reports.generator import ReportBuilder

        seen = {}

        class Capture:
            metadata = AppendixToolingManifestModule().metadata

            def render(self, db_conn, evidence_id, config):
                seen.update(config)
                return "<p>captured</p>"

            def get_default_title(self):
                return "Capture"

        monkeypatch.setattr(
            generator_module,
            "get_appendix_modules",
            lambda conn, evidence_id: [{"module_id": "appendix_tooling_manifest", "config": {}, "title": ""}],
        )
        conn = sqlite3.connect(":memory:")
        try:
            builder = ReportBuilder(conn, evidence_id=1)
            monkeypatch.setattr(builder._appendix_registry, "get_module", lambda module_id: Capture())
            builder.set_date_format("eu")
            builder.set_author_info(date="2026-12-11")
            builder.load_appendix_from_db()
        finally:
            conn.close()

        assert seen["_report_date"] == "11.12.2026"
