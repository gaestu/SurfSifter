"""What every registered extractor declares for the ingestion frame (issue #155).

The frame deletes an extractor's earlier rows in the tables the extractor
declares (``ingestion_tables``). A wrong declaration is found here, for all
extractors, and not at the first ingestion of a case:

- every declared table can be replaced for this extractor (it exists, the
  extractor's rows can be told apart, it is not a record of what ran);
- the lists core keeps of who writes the shared tables equal the
  declarations;
- who declares ``extracted_files``, the tables an ingestion replaces for
  its settings, the columns left out when a tag looks for its row.
"""
from __future__ import annotations

import pytest

from core.database.helpers.ingestion_rows import (
    DISCOVERED_BY_ADDED_TABLES,
    NEVER_REPLACED_TABLES,
    SHARED_TABLE_WRITERS,
    SINGLE_WRITER_TABLES,
    ExtractorRows,
)
from extractors._shared.ingestion_frame import ingestion_frame
from extractors.base import BaseExtractor
from extractors.extractor_registry import ExtractorRegistry


def _extractors() -> dict:
    registry = ExtractorRegistry()
    return {name: registry.get(name) for name in sorted(registry.list_names())}


EXTRACTORS = _extractors()


@pytest.mark.parametrize("name", sorted(EXTRACTORS))
def test_the_declared_tables_can_be_replaced(evidence_db, name):
    extractor = EXTRACTORS[name]
    tables = tuple(extractor.ingestion_tables)
    assert isinstance(extractor.ingestion_tables, tuple), "a tuple of table names"
    assert len(set(tables)) == len(tables), "a table is named twice"

    # raises ValueError for a table that cannot be replaced for this extractor
    rows = ExtractorRows(
        evidence_db, 1, name, tables, tuple(extractor.ingestion_discovered_by) or None
    )

    assert set(rows.tables) == set(tables)
    assert not set(tables) & NEVER_REPLACED_TABLES


@pytest.mark.parametrize("name", sorted(EXTRACTORS))
def test_the_ingestion_runs_in_the_frame(name):
    method = type(EXTRACTORS[name]).run_ingestion
    assert ingestion_frame(method) is method, "run_ingestion is not framed"


@pytest.mark.parametrize("name", sorted(EXTRACTORS))
def test_the_declared_names_are_plain_names(name):
    """A name is compared with ``discovered_by`` and with its part before the first colon."""
    for declared in EXTRACTORS[name].ingestion_discovered_by:
        assert declared and ":" not in declared and "%" not in declared and "_" != declared


def test_no_two_extractors_claim_the_same_discovered_by_name():
    """Else the ingestion of one would delete the rows of the other."""
    claimed: dict = {}
    for name, extractor in EXTRACTORS.items():
        if not extractor.ingestion_tables:
            continue
        for declared in tuple(extractor.ingestion_discovered_by) or (name,):
            claimed.setdefault(declared, []).append(name)

    assert {declared: names for declared, names in claimed.items() if len(names) > 1} == {}


def test_no_declared_name_is_the_start_of_the_name_of_another_extractor_with_a_colon():
    """``<name>:...`` belongs to ``<name>``: no registered name may be such a value."""
    names = set(EXTRACTORS)
    assert [name for name in names if ":" in name] == []


def test_the_writers_of_the_shared_tables_are_the_extractors_that_declare_them():
    declared = {table: [] for table in DISCOVERED_BY_ADDED_TABLES}
    for name, extractor in EXTRACTORS.items():
        for table in extractor.ingestion_tables:
            if table in declared:
                declared[table].append(name)

    assert set(SHARED_TABLE_WRITERS) == set(DISCOVERED_BY_ADDED_TABLES) - {"browser_cache_inventory"}
    for table, writers in SHARED_TABLE_WRITERS.items():
        assert sorted(writers) == sorted(declared[table]), table
    # every one of the 14 tables has a writer
    assert [table for table, writers in declared.items() if not writers] == []


def test_a_single_writer_table_is_declared_by_its_writer_only():
    for table, writer in SINGLE_WRITER_TABLES.items():
        declaring = [name for name, extractor in EXTRACTORS.items() if table in extractor.ingestion_tables]
        assert declaring in ([writer], []), table


def test_only_the_extractors_that_write_the_list_at_ingestion_declare_extracted_files():
    """``extracted_files`` says what a run copied out of the evidence. The
    other extractors write it at extraction, and an ingestion must not
    remove it. Bulk Extractor and Swiftbeaver write it at ingestion, under a
    new run id each time: without the declaration every ingestion adds the
    list once more."""
    declaring = [name for name, extractor in EXTRACTORS.items() if "extracted_files" in extractor.ingestion_tables]
    assert declaring == ["bulk_extractor", "swiftbeaver"]


@pytest.mark.parametrize("name", sorted(EXTRACTORS))
def test_the_tables_of_one_ingestion_are_declared_tables(name):
    """``ingestion_tables_for`` chooses among the declared tables; without
    settings it names what the ingestion writes by default."""
    extractor = EXTRACTORS[name]
    chosen = extractor.ingestion_tables_for({})

    assert isinstance(chosen, tuple)
    assert set(chosen) <= set(extractor.ingestion_tables)
    if type(extractor).ingestion_tables_for is BaseExtractor.ingestion_tables_for:
        assert chosen == tuple(extractor.ingestion_tables)


def test_the_carvers_replace_only_what_an_ingestion_is_set_to_import():
    bulk = EXTRACTORS["bulk_extractor"]
    assert bulk.ingestion_tables_for({"artifact_types": ["url"], "carve_images": False}) == ("urls",)
    assert bulk.ingestion_tables_for({"artifact_types": ["email", "domain"], "carve_images": True}) == (
        "emails", "domains", "image_discoveries", "extracted_files",
    )
    every_kind = bulk.ingestion_tables_for(
        {"artifact_types": sorted(bulk._TABLE_OF_ARTIFACT_TYPE), "carve_images": True}
    )
    assert set(every_kind) == set(bulk.ingestion_tables)

    swiftbeaver = EXTRACTORS["swiftbeaver"]
    assert swiftbeaver.ingestion_tables_for({}) == ("urls", "image_discoveries", "extracted_files")
    assert swiftbeaver.ingestion_tables_for({"import_images": False}) == ("urls",)
    assert swiftbeaver.ingestion_tables_for({"import_urls": False}) == ("image_discoveries", "extracted_files")


@pytest.mark.parametrize("name", sorted(EXTRACTORS))
def test_the_columns_left_out_for_tags_are_columns_of_declared_tables(evidence_db, name):
    extractor = EXTRACTORS[name]
    assert isinstance(extractor.ingestion_not_compared, dict)
    for table, columns in extractor.ingestion_not_compared.items():
        assert table in extractor.ingestion_tables, table
        existing = {row[1] for row in evidence_db.execute(f'PRAGMA table_info("{table}")')}
        assert set(columns) <= existing, f"{table}: {set(columns) - existing}"
