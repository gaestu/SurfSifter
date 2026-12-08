"""The small distribution chart per domain of URL Activity Timeline (#180)."""

from __future__ import annotations

import sqlite3
from datetime import date
from typing import Generator, List

import pytest

from core.database.connection import migrate
from core.database.manager import EVIDENCE_MIGRATIONS_DIR
from reports.modules.url_activity_timeline import UrlActivityTimelineModule
from reports.time_bins import interval_label, interval_starts

# The months of the shared axis of the grandx data, 05.2020 to 12.2025
MONTHS = [interval_label(m, "month", "eu")
          for m in interval_starts(date(2020, 5, 18), date(2025, 12, 28), "month")]


@pytest.fixture
def db() -> Generator[sqlite3.Connection, None, None]:
    conn = sqlite3.connect(":memory:")
    migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    conn.row_factory = sqlite3.Row
    yield conn
    conn.close()


def add_visits(conn, url: str, times: List[str]) -> None:
    for ts in times:
        cur = conn.execute(
            "INSERT INTO browser_history (evidence_id, url, ts_utc) VALUES (1, ?, ?)", (url, ts)
        )
        conn.execute(
            "INSERT INTO timeline (evidence_id, ts_utc, kind, ref_table, ref_id) "
            "VALUES (1, ?, 'browser_visit', 'browser_history', ?)",
            (ts, cur.lastrowid),
        )


def grandx(conn) -> None:
    """One visit in 2020, one in 2021, many from August 2025."""
    times = ["2020-05-18T15:16:37", "2021-03-02T10:00:00"]
    times += [f"2025-{month:02d}-{day:02d}T10:00:00" for month in range(8, 13) for day in range(1, 29)]
    add_visits(conn, "https://grandx.org/play", times)


def render(conn, **overrides):
    module = UrlActivityTimelineModule()
    config = module.get_default_config()
    config.update(overrides)
    return module, config


class TestDistribution:
    def test_on_by_default_with_one_axis_for_all_rows(self, db):
        grandx(db)
        add_visits(db, "https://other.example/", ["2024-02-01T10:00:00"])
        module, config = render(db)
        assert config["show_distribution"] is True
        html = module.render(db, 1, config)
        assert "col-distribution" in html
        assert "one bar per month, from 05.2020 to 12.2025" in html

    def test_single_events_stay_visible(self, db):
        grandx(db)
        module = UrlActivityTimelineModule()
        events = module._query_url_events(db, 1, "all", "all", "", "", "")
        domains = module._aggregate_by_domain(events, 1, "eu")
        axis = module._add_distribution(domains, "eu", {})
        assert axis["interval"] == "month"
        bars = domains[0]["mini_bars"]
        assert len(bars) == 68  # 05.2020 to 12.2025
        on = [(label, b["count"], b["height"]) for label, b in zip(MONTHS, bars) if b["count"]]
        assert on[0] == ("05.2020", 1, module.MINI_MIN_HEIGHT)
        assert on[1] == ("03.2021", 1, module.MINI_MIN_HEIGHT)
        assert [label for label, _, _ in on[2:]] == ["08.2025", "09.2025", "10.2025", "11.2025", "12.2025"]
        assert max(h for _, _, h in on) == 100
        assert sum(b["count"] for b in bars) == domains[0]["count"]

    def test_rows_share_the_axis(self, db):
        grandx(db)
        add_visits(db, "https://other.example/", ["2024-02-01T10:00:00", "2024-02-02T10:00:00"])
        module = UrlActivityTimelineModule()
        events = module._query_url_events(db, 1, "all", "all", "", "", "")
        domains = module._aggregate_by_domain(events, 1, "eu")
        module._add_distribution(domains, "eu", {})
        lengths = {len(d["mini_bars"]) for d in domains}
        assert lengths == {68}
        other = next(d for d in domains if d["domain"] == "other.example")
        assert [(label, b["count"], b["height"])
                for label, b in zip(MONTHS, other["mini_bars"]) if b["count"]] == [
            ("02.2024", 2, 100),
        ]

    def test_charts_for_the_first_rows_only(self, db):
        module = UrlActivityTimelineModule()
        for n in range(module.MINI_ROWS + 5):
            add_visits(db, f"https://site{n:03d}.example/", ["2024-01-01T10:00:00"])
        module, config = render(db, max_domains="all")
        html = module.render(db, 1, config)
        assert html.count('class="uat-mini-chart"') == module.MINI_ROWS
        assert html.count('<td class="col-distribution">') == module.MINI_ROWS + 5
        assert f"drawn for the first {module.MINI_ROWS} domains" in html
        # No tooltip per bar: it is not shown in the PDF and made the HTML large
        assert 'class="uat-mini-bar" title' not in html
        module, config = render(db, max_domains="50")
        assert "drawn for the first" not in module.render(db, 1, config)

    def test_off(self, db):
        grandx(db)
        module, config = render(db, show_distribution=False)
        html = module.render(db, 1, config)
        assert 'class="col-distribution"' not in html
        assert "Distribution:" not in html

    def test_url_rows_span_the_extra_column(self, db):
        grandx(db)
        module, config = render(db, show_urls=True)
        html = module.render(db, 1, config)
        assert 'class="col-url" colspan="4"' in html
        module, config = render(db, show_urls=True, show_distribution=False)
        assert 'class="col-url" colspan="3"' in module.render(db, 1, config)

    def test_a_far_off_time_gives_a_note_not_a_chart(self, db):
        add_visits(db, "https://a.example/", ["2024-01-01T10:00:00", "2999-01-01T10:00:00"])
        module, config = render(db)
        html = module.render(db, 1, config)
        assert 'class="col-distribution"' not in html
        assert "No distribution is drawn" in html
        assert "2024" in html and "2999" in html
