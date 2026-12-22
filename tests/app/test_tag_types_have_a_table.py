"""Every kind of row the application tags is known to the ingestion (issue #189).

A tag points at the id of a row. When an ingestion replaces the row, the tag
goes to the equal new row; ``TAG_ARTIFACT_TABLES`` says which table the kind
of a tag means. A kind the application uses and the map does not know would
stay behind on an id that is gone. This compares both lists.
"""
from __future__ import annotations

import ast
from pathlib import Path

from app.common.constants import ARTIFACT_DISPLAY_NAMES
from core.database.helpers.ingestion_rows import TAG_ARTIFACT_TABLES
from tests.extractors.reingest_fixtures._base import registry

APP = Path(__file__).resolve().parents[2] / "src" / "app"

# Kinds of rows no ingestion replaces, and why
NOT_REPLACED = {
    "image": "the pictures are kept by themselves; only those nobody finds any more are removed, with their tags",
    "file_list": "the file list replaces its tags itself",
    "download": "written by the downloads of the investigator",
    "timeline": "built from the artifacts, by the Timeline tab",
    "stored_site": "computed from the storage tables",
}

# Kinds in the map that no view uses: words of earlier versions, whose tags are in existing cases
EARLIER_WORDS = {"browser_downloads", "bookmarks", "cookies", "history", "jump_list_entry"}


def _kinds_of_the_views() -> dict:
    """Kind -> source file, from every ``ARTIFACT_TYPE...`` of a class under src/app."""
    kinds = {}
    for path in sorted(APP.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.ClassDef):
                continue
            for statement in node.body:
                targets = statement.targets if isinstance(statement, ast.Assign) else [
                    getattr(statement, "target", None)
                ]
                value = getattr(statement, "value", None)
                if (
                    any(isinstance(t, ast.Name) and t.id.startswith("ARTIFACT_TYPE") for t in targets)
                    and isinstance(value, ast.Constant) and isinstance(value.value, str) and value.value
                ):
                    kinds[value.value] = path.relative_to(APP).as_posix()
    return kinds


def test_every_kind_the_application_tags_has_its_table():
    views = _kinds_of_the_views()
    assert len(views) > 20, "the scan finds the models"

    unknown = {
        kind: views.get(kind, "app/common/constants.py")
        for kind in {*views, *ARTIFACT_DISPLAY_NAMES} if kind not in TAG_ARTIFACT_TABLES and kind not in NOT_REPLACED
    }

    assert unknown == {}, "add the kind to TAG_ARTIFACT_TABLES, or to NOT_REPLACED here with the reason"
    assert set(NOT_REPLACED).isdisjoint(TAG_ARTIFACT_TABLES)


def test_the_map_has_no_kind_nobody_uses():
    used = {*_kinds_of_the_views(), *ARTIFACT_DISPLAY_NAMES, "url"}

    assert set(TAG_ARTIFACT_TABLES) - used == EARLIER_WORDS - used
    assert EARLIER_WORDS <= set(TAG_ARTIFACT_TABLES)


def test_every_table_of_the_map_is_one_an_ingestion_replaces():
    names = registry()
    replaced = {table for name in names.list_names() for table in names.get(name).ingestion_tables}

    assert set(TAG_ARTIFACT_TABLES.values()) - replaced == set()
