"""Tests for the URL Visit Timeline report module (#180)."""

from __future__ import annotations

import importlib.util
import re
import sqlite3
from pathlib import Path
from datetime import date, datetime, timedelta
from typing import Any, Dict, Generator, Optional

import pytest

from core.database.connection import migrate
from core.database.helpers.tags import insert_tag, insert_tag_association
from core.database.manager import EVIDENCE_MIGRATIONS_DIR
from reports.database.helpers import _ensure_table, insert_custom_section
from reports.database.module_helpers import get_section_modules, insert_section_module
from reports.locales import get_translations
from reports.modules import ModuleRegistry
from reports.modules.url_visit_timeline import UrlVisitTimelineModule
from reports.modules.url_visit_timeline.module import (
    MAX_AUTO_BARS,
    MAX_BARS,
    RECORD_SOURCES,
    Record,
    build_bars,
    build_calendar,
    build_periods,
    choose_interval,
    count_intervals,
    fit_interval,
    parse_record_time,
    registrable_domain,
    url_domain,
)

EV = 1


# =============================================================================
# Fixtures and helpers
# =============================================================================


@pytest.fixture
def module() -> UrlVisitTimelineModule:
    return UrlVisitTimelineModule()


@pytest.fixture
def db() -> Generator[sqlite3.Connection, None, None]:
    """Evidence database with the real schema and no rows.

    Rows come as ``sqlite3.Row``, as on the connection the application
    hands to the report modules.
    """
    conn = sqlite3.connect(":memory:")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


def add_url(conn, url: str, evidence_id: int = EV) -> int:
    cur = conn.execute(
        "INSERT INTO urls (evidence_id, url, domain, discovered_by) VALUES (?, ?, ?, 'test')",
        (evidence_id, url, url_domain(url)),
    )
    return cur.lastrowid


def tag_url(conn, url_id: int, tag: str = "Suspicious") -> None:
    row = conn.execute("SELECT id FROM tags WHERE name = ?", (tag,)).fetchone()
    tag_id = row[0] if row else insert_tag(conn, EV, tag)
    insert_tag_association(conn, tag_id, EV, "url", url_id)


def match_url(conn, url_id: int, list_name: str = "Gambling") -> None:
    conn.execute(
        "INSERT INTO url_matches (evidence_id, url_id, list_name, match_type) VALUES (?, ?, ?, 'domain')",
        (EV, url_id, list_name),
    )


def visit(conn, url: str, ts: Optional[str], *, browser="chrome", profile="Default",
          source="C:/Users/a/History", evidence_id: int = EV) -> None:
    conn.execute(
        "INSERT INTO browser_history (evidence_id, url, ts_utc, browser, profile, source_path) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (evidence_id, url, ts, browser, profile, source),
    )


def download(conn, url: str, ts: Optional[str]) -> None:
    conn.execute(
        "INSERT INTO browser_downloads (evidence_id, browser, url, start_time_utc, source_path) "
        "VALUES (?, 'chrome', ?, ?, 'C:/History')",
        (EV, url, ts),
    )


def bookmark(conn, url: str, ts: Optional[str]) -> None:
    conn.execute(
        "INSERT INTO bookmarks (evidence_id, browser, url, date_added_utc, source_path) "
        "VALUES (?, 'chrome', ?, ?, 'C:/Bookmarks')",
        (EV, url, ts),
    )


def session_tab(conn, url: str, ts: Optional[str]) -> None:
    conn.execute(
        "INSERT INTO session_tab_history (evidence_id, browser, url, timestamp_utc, run_id, source_path) "
        "VALUES (?, 'chrome', ?, ?, 'run-1', 'C:/Sessions/Session_1')",
        (EV, url, ts),
    )


def cookie(conn, domain: str, created: Optional[str], accessed: Optional[str]) -> None:
    conn.execute(
        "INSERT INTO cookies (evidence_id, browser, name, domain, creation_utc, last_access_utc, source_path) "
        "VALUES (?, 'chrome', 'sid', ?, ?, ?, 'C:/Cookies')",
        (EV, domain, created, accessed),
    )


def config(**overrides: Any) -> Dict[str, Any]:
    base = UrlVisitTimelineModule().get_default_config()
    base.update(overrides)
    return base


def blocks_of(module, conn, **overrides) -> list:
    return module.build_context(conn, EV, config(**overrides))["blocks"]


def bar_totals(block) -> list:
    return [bar["visits"] + bar["traces"] for bar in block["bars"]]


URL = "https://casino.example.com/play"


# =============================================================================
# Registration
# =============================================================================


class TestRegistration:
    def test_listed_under_timeline(self):
        registry = ModuleRegistry()
        assert registry.is_registered("url_visit_timeline")
        names = [m.module_id for m in registry.list_modules_by_category()["Timeline"]]
        assert "url_visit_timeline" in names
        # The old module stays
        assert "url_activity_timeline" in names

    def test_can_be_added_twice_with_different_settings(self, db, module):
        rdb = sqlite3.connect(":memory:")
        rdb.row_factory = sqlite3.Row
        _ensure_table(rdb)
        section = insert_custom_section(rdb, evidence_id=EV, title="Timeline")
        insert_section_module(rdb, section, "url_visit_timeline", config(grouping="url", url_contains="casino"))
        insert_section_module(rdb, section, "url_visit_timeline", config(grouping="domain", url_contains="example"))
        stored = get_section_modules(rdb, section)
        assert [m["config"]["grouping"] for m in stored] == ["url", "domain"]

        visit(db, URL, "2024-01-01T10:00:00+00:00")
        visit(db, "https://www.example.com/", "2024-01-02T10:00:00+00:00")
        blocks = [module.build_context(db, EV, m["config"])["blocks"] for m in stored]
        assert [[(b["key"], b["visits"]) for b in found] for found in blocks] == [
            [(URL, 1)], [("example.com", 2)],
        ]


# =============================================================================
# Counting
# =============================================================================


class TestCounting:
    def test_thirty_visits_on_ten_days(self, db, module):
        """The example of the acceptance criteria."""
        tag_url(db, add_url(db, URL))
        start = datetime(2024, 3, 1, 9, 0, 0)
        for day in range(10):
            for n in range(3):
                visit(db, URL, (start + timedelta(days=day * 2, hours=n)).isoformat() + "+00:00")

        [block] = blocks_of(module, db, tag_filter="any_tag", interval="day")
        non_empty = [t for t in bar_totals(block) if t]
        assert len(non_empty) == 10
        assert sum(non_empty) == 30
        assert len(block["bars"]) == 19  # every day from the first to the last
        assert block["visits"] == 30
        assert block["first_seen"] == "01.03.2024 09:00:00"
        assert block["last_seen"] == "19.03.2024 11:00:00"
        assert block["max_count"] == 3

    def test_each_trace_kind_in_exact_mode(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        download(db, URL, "2024-01-02T10:00:00Z")
        bookmark(db, URL, "2024-01-03T10:00:00Z")
        session_tab(db, URL, "2024-01-04T10:00:00Z")
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["visits"] == 1
        assert [(t["label"], t["count"]) for t in block["traces"]] == [
            ("Download", 1), ("Bookmark", 1), ("Session tab entry", 1),
        ]
        assert sum(bar["traces"] for bar in block["bars"]) == 3

    def test_exact_mode_does_not_count_cookies(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        cookie(db, "casino.example.com", "2024-01-01T09:00:00Z", "2024-01-05T09:00:00Z")
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["traces"] == []
        assert bar_totals(block) == [1]

    def test_exact_mode_counts_only_the_exact_url(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL + "?page=2", "2024-01-01T11:00:00Z")
        blocks = blocks_of(module, db, url_contains="casino")
        assert {b["key"]: b["visits"] for b in blocks} == {URL: 1, URL + "?page=2": 1}

    def test_domain_mode_counts_all_urls_and_cookies_of_the_domain(self, db, module):
        tag_url(db, add_url(db, URL))
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, "https://www.example.com/news", "2024-01-02T10:00:00Z")
        visit(db, "http://example.com:8080/", "2024-01-03T10:00:00Z")
        visit(db, "https://notexample.com/", "2024-01-03T10:00:00Z")
        download(db, "https://cdn.example.com/file.zip", "2024-01-04T10:00:00Z")
        cookie(db, ".example.com", "2024-01-01T08:00:00Z", "2024-01-05T08:00:00Z")
        cookie(db, "mail.example.com", "2024-01-02T08:00:00Z", None)
        cookie(db, ".other.org", "2024-01-02T08:00:00Z", "2024-01-02T09:00:00Z")

        [block] = blocks_of(module, db, tag_filter="any_tag", grouping="domain")
        assert block["key"] == "example.com"
        assert block["visits"] == 3
        assert {t["label"]: t["count"] for t in block["traces"]} == {
            "Download": 1, "Cookie created": 2, "Cookie last access": 1,
        }
        # The cookie without a last access time is a record without a time
        assert block["untimed"] == 1
        assert sum(bar_totals(block)) == 7

    def test_domain_mode_with_multi_part_suffix(self, db, module):
        visit(db, "https://shop.example.co.uk/", "2024-01-01T10:00:00Z")
        visit(db, "https://example.co.uk/", "2024-01-02T10:00:00Z")
        visit(db, "https://other.co.uk/", "2024-01-02T10:00:00Z")
        blocks = blocks_of(module, db, url_contains="example", grouping="domain")
        assert [(b["key"], b["visits"]) for b in blocks] == [("example.co.uk", 2)]

    def test_traces_off_counts_only_visits(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        bookmark(db, URL, "2024-01-01T11:00:00Z")
        cookie(db, ".example.com", "2024-01-01T08:00:00Z", None)
        for grouping, text in (("url", "casino"), ("domain", "example")):
            [block] = blocks_of(module, db, url_contains=text, grouping=grouping,
                                include_traces=False)
            assert block["traces"] == []
            assert block["untimed"] == 0
            assert [(b["visits"], b["traces"]) for b in block["bars"]] == [(1, 0)]
            assert block["has_traces"] is False

        html = module.render(db, EV, config(url_contains="casino", include_traces=False))
        assert 'uvt-swatch uvt-swatch-visits' in html
        assert 'uvt-swatch uvt-swatch-traces' not in html
        assert "not counted" in html

    def test_a_visit_in_two_sources_is_counted_twice(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z", profile="Default", source="C:/Default/History")
        visit(db, URL, "2024-01-01T10:00:00Z", profile="Profile 1", source="C:/Profile 1/History")
        [block] = blocks_of(module, db, url_contains="casino", show_records=True)
        assert block["visits"] == 2
        assert [r["source_path"] for r in block["records"]] == [
            "C:/Default/History", "C:/Profile 1/History",
        ]

    def test_records_without_a_time(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, None)
        visit(db, URL, "")
        visit(db, URL, "not a time")
        bookmark(db, URL, None)
        [block] = blocks_of(module, db, url_contains="casino", show_records=True)
        assert block["visits"] == 1
        assert block["untimed"] == 4
        assert bar_totals(block) == [1]
        # Listed last in the table of records, without a time
        assert [r["time"] for r in block["records"]] == ["01.01.2024 10:00:00", "", "", "", ""]
        html = module.render(db, EV, config(url_contains="casino", show_records=True))
        assert "Records without a time (not in the chart): 4" in html
        assert "no time" in html

    def test_url_with_only_untimed_records_still_gets_a_block(self, db, module):
        visit(db, URL, None)
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["bars"] == []
        assert block["untimed"] == 1

    def test_other_evidence_is_not_counted(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, "2024-01-02T10:00:00Z", evidence_id=2)
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["visits"] == 1

    def test_times_with_offset_are_converted_to_utc(self, db, module):
        visit(db, URL, "2024-01-01T23:30:00-02:00")  # 2024-01-02 01:30 UTC
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["first_seen"] == "02.01.2024 01:30:00"
        assert block["bars"][0]["start"] == date(2024, 1, 2)


# =============================================================================
# Choosing the URLs
# =============================================================================


class TestSelection:
    def test_without_a_choice_a_message_and_no_chart(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        context = module.build_context(db, EV, config())
        assert context["blocks"] == []
        assert "No URLs chosen" in context["message"]
        html = module.render(db, EV, config(url_contains=" , "))
        assert "No URLs chosen" in html
        assert 'class="uvt-bar"' not in html
        assert module.validate_config(config())

    def test_criteria_combine_with_or(self, db, module):
        tagged = "https://tagged.example/"
        matched = "https://matched.example/"
        text = "https://casino-text.example/"
        other = "https://other.example/"
        tag_url(db, add_url(db, tagged))
        match_url(db, add_url(db, matched))
        add_url(db, text)
        add_url(db, other)
        for url in (tagged, matched, text, other):
            visit(db, url, "2024-01-01T10:00:00Z")

        keys = {b["key"] for b in blocks_of(
            module, db, tag_filter="any_tag", match_filter="any_match", url_contains="casino")}
        assert keys == {tagged, matched, text}
        assert not module.validate_config(config(match_filter="any_match"))

    def test_specific_tag_and_list(self, db, module):
        a, b = "https://a.example/", "https://b.example/"
        tag_url(db, add_url(db, a), "One")
        tag_url(db, add_url(db, b), "Two")
        match_url(db, 1, "ListA")
        match_url(db, 2, "ListB")
        visit(db, a, "2024-01-01T10:00:00Z")
        visit(db, b, "2024-01-01T10:00:00Z")
        assert [x["key"] for x in blocks_of(module, db, tag_filter="tag:Two")] == [b]
        assert [x["key"] for x in blocks_of(module, db, match_filter="list:ListA")] == [a]

        tags = module.get_dynamic_options("tag_filter", db)
        assert ("tag:One", "Tag: One") in tags and tags[0][0] == "none"
        lists = module.get_dynamic_options("match_filter", db)
        assert ("list:ListB", "List: ListB") in lists

    def test_contains_finds_a_visit_url_without_a_urls_row(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        assert [b["key"] for b in blocks_of(module, db, url_contains="CASINO")] == [URL]

    def test_contains_per_domain_matches_the_domain(self, db, module):
        """A search for the text in another site's URL does not choose that site."""
        visit(db, "https://www.google.com/search?q=casino", "2024-01-01T10:00:00Z")
        visit(db, URL, "2024-01-01T11:00:00Z")
        keys = [b["key"] for b in blocks_of(module, db, url_contains="casino", grouping="domain")]
        assert keys == []  # example.com does not contain "casino"
        keys = [b["key"] for b in blocks_of(module, db, url_contains="example", grouping="domain")]
        assert keys == ["example.com"]

    def test_limit_and_order(self, db, module):
        counts = {"https://a.example/": 2, "https://b.example/": 5, "https://c.example/": 2,
                  "https://d.example/": 1}
        for url, n in counts.items():
            for i in range(n):
                visit(db, url, f"2024-01-0{i + 1}T10:00:00Z")
        bookmark(db, "https://c.example/", "2024-01-01T09:00:00Z")
        add_url(db, "https://e.example/")  # chosen, but without records

        context = module.build_context(db, EV, config(url_contains=".example", limit="10"))
        assert [b["key"] for b in context["blocks"]] == [
            "https://b.example/", "https://c.example/", "https://a.example/", "https://d.example/",
        ]
        assert context["without_records"] == 1
        assert context["hidden_by_limit"] == 0

        many = [f"https://site{i:02d}.example/" for i in range(12)]
        for url in many:
            visit(db, url, "2024-02-01T10:00:00Z")
        context = module.build_context(db, EV, config(url_contains="site", limit="10"))
        assert len(context["blocks"]) == 10
        assert context["hidden_by_limit"] == 2
        html = module.render(db, EV, config(url_contains="site", limit="10"))
        assert "2 more URLs or domains were chosen and are not shown (limit 10)." in html


# =============================================================================
# Intervals and period
# =============================================================================


class TestIntervals:
    def test_choose_interval(self):
        start = date(2024, 1, 1)
        assert choose_interval(start, start) == "day"
        assert choose_interval(start, start + timedelta(days=MAX_AUTO_BARS - 1)) == "day"
        assert choose_interval(start, start + timedelta(days=MAX_AUTO_BARS)) == "week"
        # 2024-01-01 is a Monday: 120 weeks fit, 121 do not
        assert choose_interval(start, start + timedelta(weeks=MAX_AUTO_BARS - 1, days=6)) == "week"
        assert choose_interval(start, start + timedelta(weeks=MAX_AUTO_BARS)) == "month"

    def test_count_intervals(self):
        assert count_intervals(date(2024, 1, 7), date(2024, 1, 8), "week") == 2  # Sunday, Monday
        assert count_intervals(date(2023, 12, 31), date(2024, 2, 1), "month") == 3
        assert count_intervals(date(2024, 1, 1), date(2024, 1, 31), "day") == 31

    @pytest.mark.parametrize("days, expected", [(30, "day"), (200, "week"), (1500, "month")])
    def test_automatic_interval_keeps_the_chart_small(self, db, module, days, expected):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, (datetime(2024, 1, 1, 10) + timedelta(days=days)).isoformat())
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["interval"] == expected
        assert len(block["bars"]) <= MAX_AUTO_BARS

    def test_fixed_interval_is_used_as_chosen(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")  # Monday
        visit(db, URL, "2024-01-07T10:00:00Z")  # Sunday, same week
        visit(db, URL, "2024-01-08T10:00:00Z")  # Monday, next week
        visit(db, URL, "2024-02-15T10:00:00Z")
        [week] = blocks_of(module, db, url_contains="casino", interval="week")
        assert week["interval"] == "week"
        assert bar_totals(week)[:2] == [2, 1]
        assert week["bars"][0]["start"] == date(2024, 1, 1)
        [month] = blocks_of(module, db, url_contains="casino", interval="month")
        assert bar_totals(month) == [3, 1]
        assert month["first_label"] == "01.2024" and month["last_label"] == "02.2024"
        [day] = blocks_of(module, db, url_contains="casino", interval="day")
        assert len(day["bars"]) == 46

    def test_fit_interval(self):
        start = date(2024, 1, 1)
        assert fit_interval(start, start + timedelta(days=MAX_BARS - 1), "day") == "day"
        assert fit_interval(start, start + timedelta(days=MAX_BARS), "day") == "week"
        assert fit_interval(date(2000, 1, 1), date(2999, 1, 1), "day") == "year"
        assert fit_interval(date(1000, 1, 1), date(2999, 1, 1), "month") is None

    def test_a_far_off_time_does_not_make_thousands_of_bars(self, db, module):
        """A single implausible time from the evidence (year 2999)."""
        for day in range(1, 29):
            visit(db, URL, f"2024-03-{day:02d}T10:00:00Z")
        cookie(db, ".example.com", "2024-03-01T09:00:00Z", "2999-01-01T00:00:00Z")
        [block] = blocks_of(module, db, url_contains="example", grouping="domain")
        assert block["interval"] == "year"
        assert len(block["bars"]) == 2999 - 2024 + 1
        assert block["last_label"] == "2999"
        assert any("01.01.2999 00:00:00" in note for note in block["chart_notes"])

        [day] = blocks_of(module, db, url_contains="example", grouping="domain", interval="day")
        assert day["interval"] == "year"
        assert len(day["bars"]) <= MAX_BARS
        assert any("One bar per day would give more than" in note for note in day["chart_notes"])
        html = module.render(db, EV, config(url_contains="example", grouping="domain",
                                            interval="day"))
        assert html.count('class="uvt-bar"') <= MAX_BARS
        assert "the chart uses one bar per year" in html

    def test_fixed_interval_too_fine_is_made_coarser_with_a_note(self, db, module):
        visit(db, URL, "2020-01-01T10:00:00Z")
        visit(db, URL, "2024-12-31T10:00:00Z")
        [block] = blocks_of(module, db, url_contains="casino", interval="day")
        assert block["interval"] == "week"
        assert len(block["bars"]) <= MAX_BARS
        assert len(block["chart_notes"]) == 2
        [auto] = blocks_of(module, db, url_contains="casino")
        assert auto["interval"] == "month" and auto["chart_notes"] == []

    def test_a_span_over_the_maximum_draws_no_chart(self, db, module):
        visit(db, URL, "0900-01-01T10:00:00Z")
        visit(db, URL, "2024-01-01T10:00:00Z")
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["bars"] == []
        assert block["visits"] == 2
        assert "no chart is drawn" in block["chart_notes"][0]
        html = module.render(db, EV, config(url_contains="casino"))
        assert 'class="uvt-bar"' not in html
        assert "no chart is drawn" in html

    def test_a_time_outside_the_range_in_utc_is_a_record_without_a_time(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, "9999-12-31T23:00:00-05:00")
        [block] = blocks_of(module, db, url_contains="casino")
        assert block["visits"] == 1
        assert block["untimed"] == 1

    def test_the_last_day_there_is(self, db, module):
        visit(db, URL, "9999-12-30T10:00:00Z")
        visit(db, URL, "9999-12-31T23:59:59Z")
        for interval in ("day", "week", "month", "auto"):
            [block] = blocks_of(module, db, url_contains="casino", interval=interval)
            assert sum(bar_totals(block)) == 2

    def test_period_limits_records_and_chart(self, db, module):
        for day in (1, 5, 10, 15, 20):
            visit(db, URL, f"2024-01-{day:02d}T10:00:00Z")
        visit(db, URL, "2024-01-15T23:59:59Z")
        visit(db, URL, None)
        [block] = blocks_of(module, db, url_contains="casino",
                            date_from="2024-01-05", date_to="2024-01-15", interval="day")
        assert block["visits"] == 4
        assert block["first_seen"] == "05.01.2024 10:00:00"
        assert block["last_seen"] == "15.01.2024 23:59:59"
        assert block["bars"][0]["start"] == date(2024, 1, 5)
        assert block["bars"][-1]["start"] == date(2024, 1, 15)
        assert block["untimed"] == 1

    def test_a_url_without_records_in_the_period_is_left_out(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        context = module.build_context(db, EV, config(url_contains="casino", date_from="2024-02-01"))
        assert context["blocks"] == []
        assert context["without_records"] == 1
        assert context["message"] == "No records found for the chosen URLs."

    @pytest.mark.parametrize("field, value", [
        ("date_from", "2024-13-01"), ("date_to", "01.02.2024"), ("date_from", "2024-1-1"),
    ])
    def test_invalid_date_is_reported(self, db, module, field, value):
        visit(db, URL, "2024-01-01T10:00:00Z")
        cfg = config(url_contains="casino", **{field: value})
        context = module.build_context(db, EV, cfg)
        assert context["blocks"] == []
        assert value in context["message"]
        assert any("YYYY-MM-DD" in error for error in module.validate_config(cfg))

    def test_from_after_to_is_reported(self, db, module):
        cfg = config(url_contains="casino", date_from="2024-02-01", date_to="2024-01-01")
        assert "after" in module.build_context(db, EV, cfg)["message"]
        assert "From Date is after To Date" in module.validate_config(cfg)


# =============================================================================
# Helpers
# =============================================================================


def rec(ts: str, is_visit: bool = True) -> Record:
    return Record(key="k", kind="visit" if is_visit else "bookmark", is_visit=is_visit,
                  time=parse_record_time(ts), value="v", table="t", row_id=0)


def grandx(conn) -> None:
    """One visit in 2020, one in 2021, many from August 2025."""
    visit(conn, "https://grandx.org/a", "2020-05-18T15:16:37Z")
    visit(conn, "https://grandx.org/b", "2021-03-02T10:00:00Z")
    for month in range(8, 13):
        for day in range(1, 29):
            visit(conn, "https://grandx.org/c", f"2025-{month:02d}-{day:02d}T10:00:00Z")


class TestDistributionViews:
    def test_presence_strip_marks_every_interval_with_records(self, db, module):
        grandx(db)
        [block] = blocks_of(module, db, url_contains="grandx", grouping="domain")
        assert block["interval"] == "month"
        html = module.render(db, EV, config(url_contains="grandx", grouping="domain"))
        assert html.count('class="uvt-presence-cell uvt-presence-on"') == 7
        assert html.count('class="uvt-presence-cell') == len(block["bars"]) == 68
        assert "Interval with at least one record" in html

    def test_periods_of_activity(self, db, module):
        grandx(db)
        [block] = blocks_of(module, db, url_contains="grandx", grouping="domain")
        assert block["period_gap"] == 30
        assert [(p["first"], p["records"], p["days"], p["gap_before"]) for p in block["periods"]] == [
            ("18.05.2020 15:16:37", 1, 1, None),
            ("02.03.2021 10:00:00", 1, 1, 287),
            ("01.08.2025 10:00:00", 140, 140, 1612),
        ]
        assert block["periods"][-1]["last"] == "28.12.2025 10:00:00"
        html = module.render(db, EV, config(url_contains="grandx", grouping="domain"))
        assert "Periods of activity" in html
        assert "more than 30 days without records" in html
        assert "Days without records before" in html

    def test_build_periods(self):
        """The gap is the number of days without records between two records."""
        records = [rec("2024-01-01T10:00:00"), rec("2024-01-02T23:00:00", is_visit=False),
                   rec("2024-01-05T01:00:00"), rec("2024-01-05T02:00:00")]
        # 3 and 4 January have no records: 2 days, more than 1
        assert [(p["records"], p["visits"], p["days"], p["gap_before"])
                for p in build_periods(records, 1)] == [(2, 1, 2, None), (2, 2, 1, 2)]
        # 2 days are not more than 2
        assert len(build_periods(records, 2)) == 1
        # One day without records (3 January) is not more than 1
        assert len(build_periods([rec("2024-01-02T10:00:00"), rec("2024-01-04T10:00:00")], 1)) == 1
        # 30 days without records (2 to 31 January) are not more than 30
        assert len(build_periods([rec("2024-01-01T10:00:00"), rec("2024-02-01T10:00:00")], 30)) == 1
        assert len(build_periods([rec("2024-01-01T10:00:00"), rec("2024-02-02T10:00:00")], 30)) == 2
        # Consecutive days are one period with no days in between
        assert len(build_periods([rec("2024-01-01T23:59:59"), rec("2024-01-02T00:00:00")], 0)) == 1
        assert build_periods([], 30) == []

    def test_periods_off_and_capped(self, db, module):
        # Two days without records between the records: a new period with gap 1
        for day in range(0, 3 * (module.MAX_PERIODS + 5), 3):
            visit(db, URL, f"{date(2024, 1, 1) + timedelta(days=day)}T10:00:00Z")
        [off] = blocks_of(module, db, url_contains="casino", period_gap="off")
        assert off["periods"] == []
        assert 'class="uvt-periods"' not in module.render(
            db, EV, config(url_contains="casino", period_gap="off"))
        [capped] = blocks_of(module, db, url_contains="casino", period_gap="1")
        assert len(capped["periods"]) == module.MAX_PERIODS
        assert capped["hidden_periods"] == 5
        assert "5 more periods are not listed." in module.render(
            db, EV, config(url_contains="casino", period_gap="1"))

    def test_build_calendar(self):
        records = [rec("2024-01-05T10:00:00"), rec("2024-01-05T11:00:00"),
                   rec("2024-01-05T12:00:00"), rec("2024-02-29T10:00:00"),
                   rec("2024-06-01T10:00:00")]
        rows, left_out = build_calendar(records)
        assert left_out == 0
        assert [r["kind"] for r in rows] == ["month", "month", "gap", "month"]
        jan, feb, gap, jun = rows
        assert jan["cells"][4] == {"count": 3, "level": 4}
        assert jan["cells"][5] == {"count": 0, "level": 0}
        assert jan["total"] == 3
        assert feb["cells"][28] == {"count": 1, "level": 1}
        assert feb["cells"][29] == {"count": None, "level": None}  # 30 February
        assert gap["months"] == 3
        assert len(jun["cells"]) == 31 and jun["cells"][30]["count"] is None
        assert build_calendar([]) == ([], 0)

    def test_calendar_is_capped(self, db, module):
        for n in range(module.MAX_CALENDAR_MONTHS + 3):
            visit(db, URL, f"{2000 + n // 12:04d}-{n % 12 + 1:02d}-15T10:00:00Z")
        [block] = blocks_of(module, db, url_contains="casino", show_calendar=True)
        months = [r for r in block["calendar"] if r["kind"] == "month"]
        assert len(months) == module.MAX_CALENDAR_MONTHS
        assert block["hidden_months"] == 3
        # The shade scale is set by the busiest day shown
        rows, _ = build_calendar([rec("2024-01-01T10:00:00"), rec("2024-02-01T10:00:00"),
                                  rec("2024-02-01T11:00:00")], max_months=1)
        assert rows[0]["cells"][0] == {"count": 1, "level": 4}
        html = module.render(db, EV, config(url_contains="casino", show_calendar=True))
        assert "3 more months with records are not shown." in html

    def test_day_calendar(self, db, module):
        grandx(db)
        [block] = blocks_of(module, db, url_contains="grandx", grouping="domain")
        assert block["calendar"] == []  # off by default
        [block] = blocks_of(module, db, url_contains="grandx", grouping="domain",
                            show_calendar=True)
        months = [r for r in block["calendar"] if r["kind"] == "month"]
        gaps = [r["months"] for r in block["calendar"] if r["kind"] == "gap"]
        assert [m["label"] for m in months] == [
            "05.2020", "03.2021", "08.2025", "09.2025", "10.2025", "11.2025", "12.2025",
        ]
        assert gaps == [9, 52]
        assert sum(m["total"] for m in months) == block["visits"]
        html = module.render(db, EV, config(url_contains="grandx", grouping="domain",
                                            show_calendar=True))
        assert "Records per day" in html
        assert "52 months without records" in html


class TestLayout:
    def test_chart_and_calendar_can_be_chosen_each(self, db, module):
        grandx(db)
        base = dict(url_contains="grandx", grouping="domain")
        for chart in (True, False):
            for calendar in (True, False):
                html = module.render(db, EV, config(show_chart=chart, show_calendar=calendar, **base))
                assert ('class="uvt-plot"' in html) is chart
                assert ('class="uvt-presence-strip"' in html) is chart
                assert ('class="uvt-calendar-table"' in html) is calendar
                # Summary and periods are shown either way
                assert 'class="uvt-summary"' in html
                assert 'class="uvt-periods-table"' in html
        [block] = blocks_of(module, db, show_chart=False, **base)
        assert block["bars"] == [] and block["chart_notes"] == []
        assert module.get_default_config()["show_chart"] is True

    def test_periods_come_before_the_chart_and_the_calendar(self, db, module):
        grandx(db)
        html = module.render(db, EV, config(url_contains="grandx", grouping="domain",
                                            show_calendar=True, show_records=True))
        order = [html.index(f'class="{name}"') for name in (
            "uvt-summary", "uvt-periods-table", "uvt-plot", "uvt-calendar-table",
            "uvt-records-table")]
        assert order == sorted(order)

    def test_every_class_has_the_module_prefix(self):
        """A report holds the CSS of all its modules; some style general class
        names without a scope (Activity Summary: .chart-bar, a full-height
        blue bar). Before the prefix, every bar of this chart was drawn full."""
        from pathlib import Path

        import reports.modules.url_visit_timeline as package

        template = (Path(package.__file__).parent / "template.html").read_text(encoding="utf-8")
        standard = {"module-url-visit-timeline", "module-title", "module-description",
                    "empty-message", "truncation-info", "filter-info"}
        classes = set()
        for attribute in re.findall(r'class="([^"]*)"', template):
            # A tag inside the attribute adds a class or a number to one
            attribute = re.sub(r"\{%.*?%\}", " ", attribute)
            attribute = re.sub(r"\{\{.*?\}\}", "", attribute)
            classes.update(attribute.split())
        assert classes
        stray = sorted(c for c in classes if c and c not in standard and not c.startswith("uvt-"))
        assert stray == []

    def test_bars_keep_their_heights_next_to_activity_summary(self, db, module):
        """With the Activity Summary module in the same report its global
        .chart-bar rule does not reach the bars of this chart."""
        activity_css = (Path(__file__).resolve().parents[2] / "src/reports/modules/activity_summary/template.html").read_text(encoding="utf-8")
        assert ".chart-bar {" in activity_css  # the rule this guards against
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, "2024-01-03T10:00:00Z")
        visit(db, URL, "2024-01-03T11:00:00Z")
        html = module.render(db, EV, config(url_contains="casino"))
        assert 'class="chart-bar"' not in html
        assert 'class="uvt-bar-visits" style="height: 50.000%;"' in html


class TestDatabaseReads:
    def test_each_source_is_read_once(self, db, module):
        """The URL columns have no index: one read per table, not one per URL."""
        urls = [f"https://site{i:04d}.example/" for i in range(1200)]
        db.executemany(
            "INSERT INTO browser_history (evidence_id, url, ts_utc) VALUES (1, ?, '2024-01-01T10:00:00Z')",
            [(u,) for u in urls],
        )
        statements = []
        db.set_trace_callback(statements.append)
        try:
            context = module.build_context(db, EV, config(url_contains="site", limit="10"))
        finally:
            db.set_trace_callback(None)
        assert len(context["blocks"]) == 10
        assert context["hidden_by_limit"] == 1190
        history_reads = [s for s in statements if "FROM browser_history" in s]
        # One DISTINCT read to choose the URLs, one read of the records
        assert len(history_reads) == 2
        # No details are read without the table of records
        assert not any("source_path" in s for s in statements)

    def test_details_only_for_the_blocks_shown(self, db, module):
        for i in range(3):
            visit(db, f"https://site{i}.example/", "2024-01-01T10:00:00Z", source=f"C:/H{i}")
        visit(db, "https://site0.example/", "2024-01-02T10:00:00Z", source="C:/H0b")
        [block] = blocks_of(module, db, url_contains="site", limit="10", show_records=True)[:1]
        assert block["key"] == "https://site0.example/"
        assert [r["source_path"] for r in block["records"]] == ["C:/H0", "C:/H0b"]


class TestHelpers:
    def test_registrable_domain(self):
        assert registrable_domain("mail.example.co.uk") == "example.co.uk"
        assert registrable_domain(".Example.COM") == "example.com"
        assert registrable_domain("192.168.1.10") == "192.168.1.10"
        assert registrable_domain("localhost") == "localhost"
        assert registrable_domain("") is None
        assert url_domain("about:blank") is None
        assert url_domain("http://[broken") is None

    def test_suffix_list_is_never_fetched(self, monkeypatch):
        """tldextract must not go to the network for the suffix list."""
        from reports.modules.url_visit_timeline import module as mod

        extractor = mod._suffix_extractor()
        assert tuple(extractor.suffix_list_urls) == ()

    def test_parse_record_time(self):
        assert parse_record_time("2024-01-01T10:00:00Z") == datetime(2024, 1, 1, 10)
        assert parse_record_time("2024-01-01 10:00:00") == datetime(2024, 1, 1, 10)
        assert parse_record_time("2024-01-01T12:00:00+02:00") == datetime(2024, 1, 1, 10)
        assert parse_record_time("garbage") is None
        # In UTC these would fall outside the years 1 to 9999
        assert parse_record_time("9999-12-31T23:00:00-05:00") is None
        assert parse_record_time("0001-01-01T00:30:00+01:00") is None
        assert parse_record_time(None) is None

    def test_sources_are_listed_once(self):
        kinds = [s.kind for s in RECORD_SOURCES]
        assert len(kinds) == len(set(kinds))
        assert [s.kind for s in RECORD_SOURCES if s.is_visit] == ["visit"]
        assert {s.table for s in RECORD_SOURCES if s.by_host} == {"cookies"}


# =============================================================================
# Rendering
# =============================================================================


class TestRendering:
    def test_values_from_the_evidence_are_escaped(self, db, module):
        hostile = "https://evil.example/<script>alert(1)</script>"
        visit(db, hostile, "2024-01-01T10:00:00Z", browser="<b>br</b>", source="<i>src</i>")
        html = module.render(db, EV, config(url_contains="evil", show_records=True,
                                            show_filter_info=True))
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
        assert "<b>br</b>" not in html and "&lt;b&gt;br&lt;/b&gt;" in html
        assert "<i>src</i>" not in html

    def test_chart_markup(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        visit(db, URL, "2024-01-01T11:00:00Z")
        bookmark(db, URL, "2024-01-03T10:00:00Z")
        html = module.render(db, EV, config(url_contains="casino", show_filter_info=True))
        assert html.count('class="uvt-bar"') == 3
        assert 'class="uvt-bar-visits" style="height: 100.000%;"' in html
        assert 'class="uvt-bar-traces" style="height: 50.000%;"' in html
        assert "Highest count per interval: 2" in html
        assert "Interval: day" in html
        assert "01.01.2024" in html and "03.01.2024" in html
        assert "Times are UTC" in html
        assert "per exact URL | contains: casino" in html
        assert "<script" not in html

    def test_german(self, db, module):
        visit(db, URL, "2024-01-01T10:00:00Z")
        cfg = config(url_contains="casino", _locale="de", _translations=get_translations("de"))
        html = module.render(db, EV, cfg)
        assert "URL-Besuchsverlauf" in html
        assert "Besuche" in html and "Zeiten in UTC" in html

    def test_same_content_on_every_run(self, db, module):
        for i in range(5):
            visit(db, URL, f"2024-01-0{i + 1}T10:00:00Z")
            bookmark(db, URL, f"2024-01-0{i + 1}T11:00:00Z")
        visit(db, "https://www.example.com/", "2024-01-02T10:00:00Z")
        cookie(db, ".example.com", "2024-01-01T10:00:00Z", "2024-01-04T10:00:00Z")
        for grouping in ("url", "domain"):
            cfg = config(url_contains="example", grouping=grouping, show_records=True)
            assert module.render(db, EV, cfg) == module.render(db, EV, cfg)


@pytest.mark.skipif(
    importlib.util.find_spec("weasyprint") is None, reason="WeasyPrint not installed",
)
def test_bars_in_the_pdf(db, module):
    """The bars keep their heights in the PDF that WeasyPrint lays out."""
    import weasyprint
    from reports.generator import TEMPLATES_DIR, ReportBuilder

    for _ in range(4):
        visit(db, URL, "2024-01-01T10:00:00Z")
    visit(db, URL, "2024-01-02T10:00:00Z")
    bookmark(db, URL, "2024-01-02T11:00:00Z")
    visit(db, URL, "2024-01-04T10:00:00Z")
    html = module.render(db, EV, config(url_contains="casino"))

    builder = ReportBuilder(db, EV)
    builder.set_title("Test")
    builder.add_section("Timeline", modules=[{"title": "URL Visit Timeline", "rendered_html": html}])
    document = weasyprint.HTML(string=builder.render_report_html(),
                               base_url=str(TEMPLATES_DIR)).render()

    boxes: Dict[str, list] = {"uvt-plot": [], "uvt-bar-visits": [], "uvt-bar-traces": []}

    def walk(box):
        classes = (getattr(box, "element", None) is not None
                   and (box.element.get("class") or "").split()) or []
        for name in boxes:
            if name in classes and box.element_tag == "div":
                boxes[name].append(box)
        for child in getattr(box, "children", None) or []:
            walk(child)

    for page in document.pages:
        walk(page._page_box)

    [plot] = boxes["uvt-plot"]
    plot_height = plot.height
    assert plot_height > 0
    visits = [round(b.height / plot_height * 4, 1) for b in boxes["uvt-bar-visits"]]
    traces = [round(b.height / plot_height * 4, 1) for b in boxes["uvt-bar-traces"]]
    assert visits == [4.0, 1.0, 1.0]
    assert traces == [1.0]
    # The visit bars stand on the bottom line of the plot
    for bar in boxes["uvt-bar-visits"]:
        assert abs((bar.position_y + bar.height) - (plot.content_box_y() + plot_height)) < 0.5
