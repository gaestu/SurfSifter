"""No report module lists a filter key twice (#180).

The settings dialog keeps one widget per key (``module_picker.py``,
``self._filter_widgets[field.key]``). A key listed twice shows two fields,
and only the second is read: a value typed into the first is dropped
without a message. URL Activity Timeline listed ``date_from`` and
``date_to`` twice.
"""

from __future__ import annotations

import sqlite3
from collections import Counter
from typing import List

import pytest

from core.database.connection import migrate
from core.database.manager import EVIDENCE_MIGRATIONS_DIR
from reports.appendix import get_registry as get_appendix_registry
from reports.modules import FilterField, FilterType, ModuleRegistry
from reports.modules.url_activity_timeline import UrlActivityTimelineModule


def duplicate_keys(fields: List[FilterField]) -> List[str]:
    counts = Counter(field.key for field in fields)
    return sorted(key for key, count in counts.items() if count > 1)


def _all_module_classes():
    classes = {}
    report_registry = ModuleRegistry()
    for module_id in report_registry.get_all_module_ids():
        classes[f"modules:{module_id}"] = report_registry.get_module_class(module_id)
    appendix_registry = get_appendix_registry()
    for module_id in appendix_registry.get_all_module_ids():
        classes[f"appendix:{module_id}"] = appendix_registry.get_module_class(module_id)
    return classes


_CLASSES = _all_module_classes()


def test_the_modules_are_found():
    assert "modules:url_activity_timeline" in _CLASSES
    assert "modules:url_visit_timeline" in _CLASSES
    assert any(name.startswith("appendix:") for name in _CLASSES)


@pytest.mark.parametrize("name", sorted(_CLASSES))
def test_no_module_lists_a_filter_key_twice(name):
    fields = _CLASSES[name]().get_filter_fields()
    assert duplicate_keys(fields) == [], f"{name} lists a filter key twice"


def test_the_check_finds_a_key_listed_twice():
    fields = [
        FilterField(key="date_from", label="From Date", filter_type=FilterType.TEXT),
        FilterField(key="tag_filter", label="Tags", filter_type=FilterType.DROPDOWN),
        FilterField(key="date_from", label="From Date", filter_type=FilterType.TEXT),
    ]
    assert duplicate_keys(fields) == ["date_from"]


class TestUrlActivityTimelineDates:
    def test_one_from_and_one_to_field(self):
        keys = [f.key for f in UrlActivityTimelineModule().get_filter_fields()]
        assert keys.count("date_from") == 1
        assert keys.count("date_to") == 1

    def test_the_dates_limit_the_report(self):
        conn = sqlite3.connect(":memory:")
        migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
        conn.row_factory = sqlite3.Row
        days = ["2024-01-01", "2024-01-10", "2024-01-20"]
        for i, day in enumerate(days, start=1):
            url = f"https://day{i}.example/"
            conn.execute(
                "INSERT INTO browser_history (id, evidence_id, url, ts_utc, browser) "
                "VALUES (?, 1, ?, ?, 'chrome')",
                (i, url, f"{day}T10:00:00"),
            )
            conn.execute(
                "INSERT INTO timeline (evidence_id, ts_utc, kind, ref_table, ref_id) "
                "VALUES (1, ?, 'browser_visit', 'browser_history', ?)",
                (f"{day}T10:00:00", i),
            )
        module = UrlActivityTimelineModule()
        config = module.get_default_config()
        config.update(date_from="2024-01-05", date_to="2024-01-15")
        html = module.render(conn, 1, config)
        conn.close()

        assert "day2.example" in html
        assert "day1.example" not in html
        assert "day3.example" not in html
