"""A case of an earlier version keeps the rows of the removed extractors (#242).

Foremost Carver, Scalpel and Browser Carver were removed. No extractor, no
section and no tool requirement names them any more; what they wrote into a
case is read as before: the pictures with their sources in the image report
and in their output folders, the rows of Browser Carver, the ``process_log``
rows, the statistics and ``extracted_files``.
"""
from __future__ import annotations

import sqlite3

import pytest

from core.database import DatabaseManager
from core.database.helpers import (
    get_browser_history,
    get_browser_inventory,
    get_cookies,
    get_extracted_files,
    get_extractor_statistics_by_evidence,
    get_process_logs,
    get_urls,
)
from core.database.helpers.process_log import get_tool_call_rows
from core.export import ExportOptions, create_export_package
from core.extractor_sections import EXTRACTOR_SECTIONS
from core.image_paths import resolve_case_image_path
from core.import_case import ImportOptions, import_case
from core.process_log_service import get_extractor_run_status
from extractors.extractor_registry import ExtractorRegistry
from reports.appendix.image_list.module import AppendixImageListModule
from reports.locales import get_translations
from reports.modules.images.module import ImagesModule
from tests.fixtures.removed_extractors_case import (
    BROWSER_CARVER_RAW,
    BROWSER_CARVER_ROWS,
    EV,
    LABEL,
    PICTURES,
    REMOVED,
    RUN,
    build,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def old_case(tmp_path):
    return build(tmp_path)


@pytest.fixture
def conn(old_case):
    connection = sqlite3.connect(old_case.evidence_db_path)
    connection.row_factory = sqlite3.Row
    yield connection
    connection.close()


def test_no_extractor_section_or_tool_requirement_names_a_removed_extractor():
    registry = ExtractorRegistry()

    assert set(REMOVED).isdisjoint(registry.list_names())
    assert all(registry.get(name) is None for name in REMOVED)
    tools = {tool for name in registry.list_names() for tool in registry.get(name).metadata.requires_tools}
    assert "swiftbeaver" in tools
    assert {"foremost", "scalpel"}.isdisjoint(tools)
    for section in EXTRACTOR_SECTIONS:
        assert set(REMOVED).isdisjoint(section["extractors"]), section["name"]
    # No section is left without an extractor
    assert all(section["extractors"] or section["auto_populate"] for section in EXTRACTOR_SECTIONS)


@pytest.mark.parametrize("module", [ImagesModule, AppendixImageListModule], ids=["images", "appendix"])
def test_the_image_report_names_the_removed_carvers_as_sources(conn, module):
    html = module().render(conn, EV, {"_translations": get_translations("en"), "_locale": "en"})

    assert f"Foremost Carver: offset {PICTURES['foremost'][2]:d}" in html
    assert f"Scalpel: offset {PICTURES['scalpel'][2]:d}" in html
    assert "SwiftBeaver: offset 4096" in html


@pytest.mark.parametrize("key", ["foremost", "scalpel"])
def test_a_carved_picture_is_found_in_the_output_folder_of_its_extractor(old_case, key):
    extractor, rel_path, _offset = PICTURES[key]

    path = resolve_case_image_path(
        rel_path=rel_path, discovered_by=extractor, case_folder=old_case.case_dir, evidence_id=EV,
        evidence_label=LABEL,
    )

    assert path == old_case.evidence_dir / extractor / rel_path
    assert path.is_file()


def test_the_rows_of_browser_carver_are_read(conn):
    (inventory,) = conn.execute(
        "SELECT run_id, extraction_tool, extracted_path, discovered_by FROM browser_cache_inventory "
        "WHERE evidence_id = ?", (EV,),
    ).fetchall()
    assert tuple(inventory) == (RUN, "foremost", "carved/sqlite/00000001.sqlite", BROWSER_CARVER_ROWS)
    # The browser of the carved rows is counted with the browsers of the evidence
    assert [entry["browser"] for entry in get_browser_inventory(conn, EV)] == ["chrome"]

    (visit,) = get_browser_history(conn, EV)
    assert (visit["url"], visit["discovered_by"]) == ("https://carved.example/history", BROWSER_CARVER_ROWS)

    (cookie,) = get_cookies(conn, EV)
    assert (cookie["domain"], cookie["discovered_by"]) == ("carved.example", BROWSER_CARVER_ROWS)

    (url,) = get_urls(conn, EV)
    assert (url["url"], url["discovered_by"]) == ("https://raw.example/found", BROWSER_CARVER_RAW)


def test_the_process_log_and_the_extracted_files_of_the_removed_extractors_are_read(old_case, conn):
    names = {row["extractor_name"] for row in get_process_logs(conn, EV, limit=100)}
    assert set(REMOVED) <= names
    assert {"foremost_carver:ewfmount", "foremost_carver:foremost", "foremost_carver:fusermount"} <= names

    for name in REMOVED:
        status = get_extractor_run_status(old_case.evidence_db_path, name, EV)
        assert status["extraction"] is not None and status["extraction"]["run_id"] == RUN, name

    tools = {row["task"] for row in get_tool_call_rows(conn, EV)}
    assert {"ewfmount", "foremost", "fusermount"} <= tools

    files = {(row["extractor_name"], row["dest_filename"]) for row in get_extracted_files(conn, EV)}
    assert files == {("foremost_carver", "00123456.jpg"), ("scalpel", "00000007.jpg")}


def test_the_statistics_of_the_removed_extractors_are_read(old_case):
    manager = DatabaseManager(old_case.case_dir, case_db_path=old_case.case_db_path, enable_split=True)
    try:
        rows = get_extractor_statistics_by_evidence(manager, EV, LABEL)
    finally:
        manager.close_all()

    assert {row["extractor_name"]: row["status"] for row in rows} == {name: "success" for name in REMOVED}


def test_export_case_and_import_case_keep_the_rows_and_files_of_the_removed_extractors(old_case, tmp_path):
    package = tmp_path / "old_case.zip"
    exported = create_export_package(
        old_case.case_dir, package,
        ExportOptions(include_cached_artifacts=True, include_logs=True, include_reports=True),
    )
    assert exported.success is True, exported.error_message

    imported = import_case(package, tmp_path / "cases", ImportOptions())
    assert imported.success is True, imported.error_message

    evidence_db = imported.imported_path / old_case.evidence_db_path.relative_to(old_case.case_dir)
    for extractor, rel_path, _offset in PICTURES.values():
        carved = evidence_db.parent / extractor / rel_path
        assert carved.read_bytes() == (old_case.evidence_dir / extractor / rel_path).read_bytes(), extractor

    def counts(path):
        connection = sqlite3.connect(path)
        try:
            return {
                table: sorted(
                    connection.execute(f"SELECT {column}, COUNT(*) FROM {table} GROUP BY {column}").fetchall()
                )
                for table, column in (
                    ("image_discoveries", "discovered_by"), ("browser_cache_inventory", "discovered_by"),
                    ("browser_history", "discovered_by"), ("cookies", "discovered_by"),
                    ("urls", "discovered_by"), ("process_log", "extractor_name"),
                    ("extracted_files", "extractor_name"), ("extractor_statistics", "extractor_name"),
                )
            }
        finally:
            connection.close()

    rows = counts(evidence_db)
    assert rows == counts(old_case.evidence_db_path)
    assert {name for name, _count in rows["image_discoveries"]} == {"foremost_carver", "scalpel", "swiftbeaver"}
    assert {name for name, _count in rows["extractor_statistics"]} == set(REMOVED)
    assert (BROWSER_CARVER_ROWS, 1) in rows["browser_history"] and (BROWSER_CARVER_RAW, 1) in rows["urls"]
    assert set(REMOVED) <= {name for name, _count in rows["process_log"]}
