"""The rows of one extractor during an ingestion (issue #155).

``core.database.helpers.ingestion_rows.ExtractorRows`` finds the rows of an
extractor in a table, deletes them before the extractor writes again, names
the extractor on the new rows, carries tags over to the equal new rows and
removes pictures that no extractor finds any more. Covered here:

- whose a row is: ``discovered_by`` (the name, or ``<name>:...``),
  ``extractor_name``, a single-writer table; tables where it cannot be told;
- the delete reaches every run of the extractor and no row of another
  extractor or another evidence;
- tags: equal row, no equal row, several equal rows, columns not compared,
  the row a row belongs to (the database of an IndexedDB entry, the tab of
  a form field), one read of the new rows whatever the number of tags;
- pictures: a shared picture stays, the last find removes it and its
  matches against hash lists.
"""
from __future__ import annotations

import sqlite3

import pytest

from core.database.helpers.ingestion_rows import (
    DISCOVERED_BY_ADDED_TABLES,
    NEVER_REPLACED_TABLES,
    SINGLE_WRITER_TABLES,
    ExtractorRows,
    remove_images_without_discovery,
)

EVIDENCE = 1
OTHER_EVIDENCE = 2


# --------------------------------------------------------------- helpers
def add_url(conn, url, discovered_by, run_id="run-1", evidence_id=EVIDENCE, **more) -> int:
    values = {"evidence_id": evidence_id, "url": url, "discovered_by": discovered_by, "run_id": run_id, **more}
    cursor = conn.execute(
        f"INSERT INTO urls ({', '.join(values)}) VALUES ({', '.join('?' for _ in values)})",
        list(values.values()),
    )
    return cursor.lastrowid


def add_config(conn, key, discovered_by=None, run_id="run-1", evidence_id=EVIDENCE) -> int:
    cursor = conn.execute(
        "INSERT INTO browser_config (evidence_id, run_id, browser, config_type, config_key, source_path, "
        "discovered_by) VALUES (?, ?, 'chrome', 'preference', ?, '/Preferences', ?)",
        (evidence_id, run_id, key, discovered_by),
    )
    return cursor.lastrowid


def add_tag(conn, name, artifact_type, artifact_id, evidence_id=EVIDENCE) -> None:
    row = conn.execute(
        "SELECT id FROM tags WHERE evidence_id = ? AND name_normalized = ?", (evidence_id, name.lower())
    ).fetchone()
    tag_id = row[0] if row else conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, ?, ?)",
        (evidence_id, name, name.lower()),
    ).lastrowid
    conn.execute(
        "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) VALUES (?, ?, ?, ?)",
        (tag_id, evidence_id, artifact_type, artifact_id),
    )


def tags_of(conn, artifact_type, artifact_id) -> list:
    return [
        row[0] for row in conn.execute(
            "SELECT t.name FROM tag_associations ta JOIN tags t ON t.id = ta.tag_id "
            "WHERE ta.artifact_type = ? AND ta.artifact_id = ? ORDER BY t.name",
            (artifact_type, artifact_id),
        )
    ]


def add_image(conn, sha256, first_discovered_by="filesystem_images", evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO images (evidence_id, rel_path, filename, sha256, first_discovered_by) "
        "VALUES (?, ?, ?, ?, ?)",
        (evidence_id, f"images/{sha256}.jpg", f"{sha256}.jpg", sha256, first_discovered_by),
    ).lastrowid


def add_find(conn, image_id, discovered_by, run_id="run-1", evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) VALUES (?, ?, ?, ?)",
        (evidence_id, image_id, discovered_by, run_id),
    ).lastrowid


def column(conn, sql, params=()) -> list:
    return [row[0] for row in conn.execute(sql, params)]


def replace(conn, name, tables, write, names=None, not_compared=None) -> ExtractorRows:
    """The calls of the ingestion frame, in its order, around ``write(conn)``."""
    rows = ExtractorRows(conn, EVIDENCE, name, tables, names, not_compared)
    rows.mark()
    rows.note_tagged_rows()
    rows.note_found_images()
    rows.delete_earlier()
    write(conn)
    rows.set_discovered_by()
    return rows


# --------------------------------------------------------- whose a row is
def test_rows_are_found_by_the_name_and_by_the_name_with_a_suffix(evidence_db):
    add_url(evidence_db, "https://a.example/", "chromium_history")
    add_url(evidence_db, "https://b.example/", "chromium_history:0:run-1")
    add_url(evidence_db, "https://c.example/", "chromium_history_other")  # another extractor
    add_url(evidence_db, "https://d.example/", "firefox_history")

    rows = replace(evidence_db, "chromium_history", ["urls"], lambda conn: None)

    assert rows.deleted == {"urls": 2}
    assert column(evidence_db, "SELECT url FROM urls ORDER BY id") == [
        "https://c.example/", "https://d.example/",
    ]


def test_the_delete_reaches_every_run_of_the_extractor(evidence_db):
    add_url(evidence_db, "https://a.example/", "chromium_history", run_id="run-1")
    add_url(evidence_db, "https://a.example/", "chromium_history", run_id="run-2")
    add_url(evidence_db, "https://a.example/", "chromium_history", run_id=None)
    add_url(evidence_db, "https://other.example/", "firefox_history", run_id="run-2")

    replace(evidence_db, "chromium_history", ["urls"],
            lambda conn: add_url(conn, "https://a.example/", "chromium_history", run_id="run-3"))

    assert [tuple(row) for row in evidence_db.execute("SELECT url, run_id FROM urls ORDER BY id")] == [
        ("https://other.example/", "run-2"), ("https://a.example/", "run-3"),
    ]


def test_rows_of_another_evidence_are_not_touched(evidence_db):
    add_url(evidence_db, "https://a.example/", "chromium_history", evidence_id=OTHER_EVIDENCE)
    add_url(evidence_db, "https://a.example/", "chromium_history")

    rows = replace(evidence_db, "chromium_history", ["urls"], lambda conn: None)

    assert rows.deleted == {"urls": 1}
    assert column(evidence_db, "SELECT evidence_id FROM urls") == [OTHER_EVIDENCE]


def test_several_names_of_one_extractor(evidence_db):
    """Chromium Cache writes its rows under the names of its cache formats."""
    add_url(evidence_db, "https://a.example/", "cache_simple")
    add_url(evidence_db, "https://b.example/", "cache_blockfile:0")
    add_url(evidence_db, "https://c.example/", "cache_firefox")

    replace(evidence_db, "cache_simple", ["urls"], lambda conn: None,
            names=["cache_simple", "cache_blockfile"])

    assert column(evidence_db, "SELECT discovered_by FROM urls") == ["cache_firefox"]


def test_rows_with_an_extractor_name_column(evidence_db):
    for name in ("chromium_cookies", "firefox_cookies"):
        evidence_db.execute(
            "INSERT INTO extraction_warnings (evidence_id, run_id, extractor_name, warning_type, item_name) "
            "VALUES (?, 'run-1', ?, 'unknown_table', 'x')",
            (EVIDENCE, name),
        )

    rows = replace(evidence_db, "chromium_cookies", ["extraction_warnings"], lambda conn: None)

    assert rows.deleted == {"extraction_warnings": 1}
    assert column(evidence_db, "SELECT extractor_name FROM extraction_warnings") == ["firefox_cookies"]


def test_a_single_writer_table_is_replaced_as_a_whole(evidence_db):
    for evidence_id in (EVIDENCE, EVIDENCE, OTHER_EVIDENCE):
        evidence_db.execute(
            "INSERT INTO tor_state (evidence_id, run_id, state_key, source_path) VALUES (?, 'run-0', 'k', '/state')",
            (evidence_id,),
        )

    rows = replace(evidence_db, "tor_state", ["tor_state"], lambda conn: None)

    assert rows.deleted == {"tor_state": 2}
    assert column(evidence_db, "SELECT evidence_id FROM tor_state") == [OTHER_EVIDENCE]


def test_a_single_writer_table_of_another_extractor_is_refused(evidence_db):
    with pytest.raises(ValueError, match="written by tor_state only"):
        ExtractorRows(evidence_db, EVIDENCE, "firefox_history", ["tor_state"])


@pytest.mark.parametrize("table", ["downloads", "timeline", "hash_matches"])
def test_a_table_without_a_way_to_tell_the_rows_is_refused(evidence_db, table):
    """Nothing is deleted from a table where the rows of all writers look alike."""
    with pytest.raises(ValueError, match="cannot be told apart"):
        ExtractorRows(evidence_db, EVIDENCE, "chromium_history", [table])


@pytest.mark.parametrize("table", sorted(NEVER_REPLACED_TABLES))
def test_records_of_what_ran_pictures_and_tags_are_never_replaced(evidence_db, table):
    """``process_log`` and ``extracted_files`` name the extractor, and still no ingestion deletes from them."""
    with pytest.raises(ValueError, match="never replaced"):
        ExtractorRows(evidence_db, EVIDENCE, "chromium_history", [table])


def test_an_unknown_table_is_refused(evidence_db):
    with pytest.raises(ValueError, match="no table"):
        ExtractorRows(evidence_db, EVIDENCE, "chromium_history", ["no_such_table"])


def test_every_single_writer_table_has_no_column_that_names_the_extractor(evidence_db):
    """A table that gets such a column is found by it; the list entry would be dead."""
    for table in SINGLE_WRITER_TABLES:
        columns = {row[1] for row in evidence_db.execute(f"PRAGMA table_info({table})")}
        assert columns, table
        assert not columns & {"discovered_by", "extractor_name"}, table


# ------------------------------------- the tables that got discovered_by
def test_the_frame_names_the_extractor_on_the_rows_it_wrote(evidence_db):
    earlier = add_config(evidence_db, "homepage", discovered_by="firefox_config")
    unattributed = add_config(evidence_db, "old", discovered_by=None)

    rows = replace(evidence_db, "chromium_config", ["browser_config"],
                   lambda conn: add_config(conn, "homepage", run_id="run-2"))

    assert rows.count_written() == {"browser_config": 1}
    assert [tuple(row) for row in evidence_db.execute(
        "SELECT id, config_key, discovered_by FROM browser_config ORDER BY id"
    )] == [
        (earlier, "homepage", "firefox_config"),
        # a row no extractor is recorded for is left alone
        (unattributed, "old", None),
        (unattributed + 1, "homepage", "chromium_config"),
    ]


def test_the_next_ingestion_replaces_the_rows_the_frame_named(evidence_db):
    replace(evidence_db, "chromium_config", ["browser_config"], lambda conn: add_config(conn, "homepage"))
    add_config(evidence_db, "homepage", discovered_by="firefox_config")

    rows = replace(evidence_db, "chromium_config", ["browser_config"],
                   lambda conn: add_config(conn, "homepage", run_id="run-2"))

    assert rows.deleted == {"browser_config": 1}
    assert sorted(tuple(row) for row in evidence_db.execute(
        "SELECT discovered_by, run_id FROM browser_config"
    )) == [("chromium_config", "run-2"), ("firefox_config", "run-1")]


def test_the_tables_that_got_the_column_have_it(evidence_db):
    for table in DISCOVERED_BY_ADDED_TABLES:
        columns = {row[1] for row in evidence_db.execute(f"PRAGMA table_info({table})")}
        assert "discovered_by" in columns, table


def test_children_are_deleted_before_their_parents(evidence_db):
    """favicon_mappings points at favicons; the declared order does not matter."""
    favicon = evidence_db.execute(
        "INSERT INTO favicons (evidence_id, run_id, browser, icon_url, source_path, discovered_by) "
        "VALUES (?, 'run-1', 'chrome', 'https://a.example/favicon.ico', '/Favicons', 'chromium_favicons')",
        (EVIDENCE,),
    ).lastrowid
    evidence_db.execute(
        "INSERT INTO favicon_mappings (evidence_id, run_id, favicon_id, page_url, browser, discovered_by) "
        "VALUES (?, 'run-1', ?, 'https://a.example/', 'chrome', 'chromium_favicons')",
        (EVIDENCE, favicon),
    )

    rows = ExtractorRows(evidence_db, EVIDENCE, "chromium_favicons", ["favicons", "favicon_mappings"])
    rows.mark()
    deleted = rows.delete_earlier()

    assert rows.tables == ["favicon_mappings", "favicons"]
    # counted where they were deleted, not as rows that went with their parent
    assert deleted == {"favicon_mappings": 1, "favicons": 1}


# -------------------------------------------------------------------- tags
def test_a_tag_is_carried_over_to_the_equal_new_row(evidence_db):
    old = add_url(evidence_db, "https://a.example/login", "chromium_history", run_id="run-1",
                  domain="a.example", first_seen_utc="2026-01-01T10:00:00+00:00")
    add_tag(evidence_db, "Relevant", "url", old)
    add_tag(evidence_db, "Login", "url", old)
    new_ids = []

    def write(conn):
        new_ids.append(add_url(conn, "https://a.example/other", "chromium_history", run_id="run-2"))
        # another run id and another extractor version: still the same artifact
        new_ids.append(add_url(conn, "https://a.example/login", "chromium_history", run_id="run-2",
                               domain="a.example", first_seen_utc="2026-01-01T10:00:00+00:00"))

    rows = replace(evidence_db, "chromium_history", ["urls"], write)
    carried = rows.carry_tags()

    assert carried.carried == 2 and carried.lost == []
    assert tags_of(evidence_db, "url", new_ids[1]) == ["Login", "Relevant"]
    assert tags_of(evidence_db, "url", new_ids[0]) == []
    assert tags_of(evidence_db, "url", old) == []


def test_a_tag_whose_row_has_no_equal_new_row_is_removed_and_named(evidence_db):
    old = add_url(evidence_db, "https://a.example/login", "chromium_history", domain="a.example",
                  first_seen_utc="2026-01-01T10:00:00+00:00")
    add_tag(evidence_db, "Relevant", "url", old)

    # the same URL, seen at another time: a row that says something else
    rows = replace(
        evidence_db, "chromium_history", ["urls"],
        lambda conn: add_url(conn, "https://a.example/login", "chromium_history", domain="a.example",
                             first_seen_utc="2026-02-02T10:00:00+00:00"),
    )
    carried = rows.carry_tags()

    assert carried.carried == 0
    assert [(lost.tag, lost.artifact_type, lost.table) for lost in carried.lost] == [
        ("Relevant", "url", "urls")
    ]
    assert "url=https://a.example/login" in carried.lost[0].row
    assert column(evidence_db, "SELECT COUNT(*) FROM tag_associations") == [0]
    # the tag itself stays, unused
    assert [tuple(row) for row in evidence_db.execute("SELECT name, usage_count FROM tags")] == [("Relevant", 0)]


def test_equal_old_rows_take_the_equal_new_rows_one_by_one(evidence_db):
    """Three equal rows, two tagged: two of the three new rows get a tag each."""
    old = [add_url(evidence_db, "https://a.example/", "chromium_history") for _ in range(3)]
    add_tag(evidence_db, "First", "url", old[0])
    add_tag(evidence_db, "Third", "url", old[2])
    new = []

    rows = replace(evidence_db, "chromium_history", ["urls"],
                   lambda conn: new.extend(add_url(conn, "https://a.example/", "chromium_history") for _ in range(3)))
    carried = rows.carry_tags()

    assert carried.carried == 2 and carried.lost == []
    assert [tags_of(evidence_db, "url", new_id) for new_id in new] == [["First"], ["Third"], []]


def test_more_tagged_old_rows_than_equal_new_rows(evidence_db):
    old = [add_url(evidence_db, "https://a.example/", "chromium_history") for _ in range(2)]
    add_tag(evidence_db, "First", "url", old[0])
    add_tag(evidence_db, "Second", "url", old[1])
    new = []

    rows = replace(evidence_db, "chromium_history", ["urls"],
                   lambda conn: new.append(add_url(conn, "https://a.example/", "chromium_history")))
    carried = rows.carry_tags()

    assert carried.carried == 1
    assert [lost.tag for lost in carried.lost] == ["Second"]
    assert tags_of(evidence_db, "url", new[0]) == ["First"]


def test_a_tag_never_lands_on_a_row_of_another_extractor(evidence_db):
    old = add_url(evidence_db, "https://a.example/", "chromium_history")
    add_tag(evidence_db, "Relevant", "url", old)
    equal_of_other = add_url(evidence_db, "https://a.example/", "firefox_history")

    rows = replace(evidence_db, "chromium_history", ["urls"], lambda conn: None)
    carried = rows.carry_tags()

    # the row of the other extractor was there before the ingestion: no new row
    assert [lost.tag for lost in carried.lost] == ["Relevant"]
    assert tags_of(evidence_db, "url", equal_of_other) == []


def test_tags_on_rows_of_another_extractor_stay(evidence_db):
    other = add_url(evidence_db, "https://a.example/", "firefox_history")
    add_tag(evidence_db, "Relevant", "url", other)

    rows = replace(evidence_db, "chromium_history", ["urls"], lambda conn: None)
    carried = rows.carry_tags()

    assert carried.carried == 0 and carried.lost == []
    assert tags_of(evidence_db, "url", other) == ["Relevant"]


def test_both_tag_types_of_a_table_are_carried(evidence_db):
    """``url`` and ``cache_entry`` both point at rows of ``urls``."""
    old = add_url(evidence_db, "https://a.example/", "cache_simple")
    add_tag(evidence_db, "Relevant", "url", old)
    add_tag(evidence_db, "Cached", "cache_entry", old)
    new = []

    rows = replace(evidence_db, "cache_simple", ["urls"],
                   lambda conn: new.append(add_url(conn, "https://a.example/", "cache_simple", run_id="run-2")))
    carried = rows.carry_tags()

    assert carried.carried == 2
    assert tags_of(evidence_db, "url", new[0]) == ["Relevant"]
    assert tags_of(evidence_db, "cache_entry", new[0]) == ["Cached"]


# ---- tags: the row a row belongs to
STORAGE = "chromium_browser_storage"


def add_idb_database(conn, origin, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO indexeddb_databases (evidence_id, run_id, browser, profile, origin, database_name, "
        "source_path, discovered_by) VALUES (?, ?, 'chrome', 'Default', ?, 'app', ?, ?)",
        (EVIDENCE, run_id, origin, f"/IndexedDB/{origin}", STORAGE),
    ).lastrowid


def add_idb_entry(conn, database_id, key, value, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO indexeddb_entries (evidence_id, run_id, database_id, object_store, key, value, "
        "discovered_by) VALUES (?, ?, ?, 'store', ?, ?, ?)",
        (EVIDENCE, run_id, database_id, key, value, STORAGE),
    ).lastrowid


IDB_TABLES = ["indexeddb_databases", "indexeddb_entries"]


def test_an_entry_of_the_database_of_another_site_is_not_the_equal_row(evidence_db):
    """Two sites hold the same key and value. The tag is on the entry of
    one of them and must not move to the entry of the other."""
    site_a = add_idb_database(evidence_db, "https://a.example")
    site_b = add_idb_database(evidence_db, "https://b.example")
    tagged = add_idb_entry(evidence_db, site_a, "user", "anna")
    add_idb_entry(evidence_db, site_b, "user", "anna")
    add_tag(evidence_db, "Relevant", "indexeddb_entry", tagged)
    new = {}

    def write(conn):
        # the other site first: its entry has the lower id
        new_b = add_idb_database(conn, "https://b.example", run_id="run-2")
        new["b"] = add_idb_entry(conn, new_b, "user", "anna", run_id="run-2")
        new_a = add_idb_database(conn, "https://a.example", run_id="run-2")
        new["a"] = add_idb_entry(conn, new_a, "user", "anna", run_id="run-2")

    carried = replace(evidence_db, STORAGE, IDB_TABLES, write).carry_tags()

    assert carried.carried == 1 and carried.lost == []
    assert tags_of(evidence_db, "indexeddb_entry", new["a"]) == ["Relevant"]
    assert tags_of(evidence_db, "indexeddb_entry", new["b"]) == []


def test_a_tag_is_removed_when_only_the_entry_of_another_site_is_left(evidence_db):
    site_a = add_idb_database(evidence_db, "https://a.example")
    tagged = add_idb_entry(evidence_db, site_a, "user", "anna")
    add_tag(evidence_db, "Relevant", "indexeddb_entry", tagged)
    new = []

    def write(conn):
        new_b = add_idb_database(conn, "https://b.example", run_id="run-2")
        new.append(add_idb_entry(conn, new_b, "user", "anna", run_id="run-2"))

    carried = replace(evidence_db, STORAGE, IDB_TABLES, write).carry_tags()

    assert carried.carried == 0
    assert [(lost.tag, lost.table) for lost in carried.lost] == [("Relevant", "indexeddb_entries")]
    assert tags_of(evidence_db, "indexeddb_entry", new[0]) == []


def add_tab(conn, url, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO session_tabs (evidence_id, browser, profile, window_id, tab_index, url, run_id, "
        "source_path, discovered_by) VALUES (?, 'chrome', 'Default', 1, 0, ?, ?, '/Sessions/Session_1', "
        "'chromium_sessions')",
        (EVIDENCE, url, run_id),
    ).lastrowid


def add_form_field(conn, tab_id, value, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO session_form_data (evidence_id, browser, profile, field_name, field_value, tab_id, "
        "run_id, source_path, discovered_by) VALUES (?, 'chrome', 'Default', 'q', ?, ?, ?, "
        "'/Sessions/Session_1', 'chromium_sessions')",
        (EVIDENCE, value, tab_id, run_id),
    ).lastrowid


def test_a_form_field_is_equal_only_in_the_same_tab(evidence_db):
    """``session_form_data.tab_id`` holds the row id of the tab: it differs
    after every ingestion, and what the tab says is compared in its place."""
    tab_a = add_tab(evidence_db, "https://a.example/search")
    tab_b = add_tab(evidence_db, "https://b.example/search")
    tagged = add_form_field(evidence_db, tab_a, "same words")
    add_form_field(evidence_db, tab_b, "same words")
    add_tag(evidence_db, "Relevant", "session_form_data", tagged)
    new = {}

    def write(conn):
        new_b = add_tab(conn, "https://b.example/search", run_id="run-2")
        new["b"] = add_form_field(conn, new_b, "same words", run_id="run-2")
        new_a = add_tab(conn, "https://a.example/search", run_id="run-2")
        new["a"] = add_form_field(conn, new_a, "same words", run_id="run-2")

    carried = replace(
        evidence_db, "chromium_sessions", ["session_tabs", "session_form_data"], write
    ).carry_tags()

    assert carried.carried == 1 and carried.lost == []
    assert tags_of(evidence_db, "session_form_data", new["a"]) == ["Relevant"]
    assert tags_of(evidence_db, "session_form_data", new["b"]) == []


# ---- tags: columns that are not compared
def add_cookie(conn, name, run_id="run-1", **more) -> int:
    values = {"evidence_id": EVIDENCE, "browser": "chrome", "name": name, "domain": "a.example",
              "run_id": run_id, "discovered_by": "chromium_cookies", **more}
    return conn.execute(
        f"INSERT INTO cookies ({', '.join(values)}) VALUES ({', '.join('?' for _ in values)})",
        list(values.values()),
    ).lastrowid


def test_what_dpapi_decrypt_wrote_into_a_row_is_not_compared(evidence_db):
    """DPAPI Decrypt fills these columns after the ingestion; the next
    ingestion of the cookie extractor writes the row without them."""
    old = add_cookie(evidence_db, "sid", encrypted=1, encrypted_value=b"v10...",
                     decrypted_value="secret", decrypt_status="decrypted")
    add_tag(evidence_db, "Relevant", "cookie", old)
    new = []

    carried = replace(
        evidence_db, "chromium_cookies", ["cookies"],
        lambda conn: new.append(add_cookie(conn, "sid", run_id="run-2", encrypted=1, encrypted_value=b"v10...")),
    ).carry_tags()

    assert carried.carried == 1 and carried.lost == []
    assert tags_of(evidence_db, "cookie", new[0]) == ["Relevant"]


def test_columns_the_extractor_names_are_not_compared(evidence_db):
    """An extractor that fills a column with the time of the ingestion
    names it (``BaseExtractor.ingestion_not_compared``)."""
    old = add_url(evidence_db, "https://a.example/", "cache_simple", first_seen_utc="2026-01-01T10:00:00+00:00")
    add_tag(evidence_db, "Relevant", "url", old)
    new = []

    carried = replace(
        evidence_db, "cache_simple", ["urls"],
        lambda conn: new.append(add_url(conn, "https://a.example/", "cache_simple", run_id="run-2",
                                        first_seen_utc="2026-03-03T10:00:00+00:00")),
        not_compared={"urls": ("first_seen_utc",)},
    ).carry_tags()

    assert carried.carried == 1 and carried.lost == []
    assert tags_of(evidence_db, "url", new[0]) == ["Relevant"]


# ---- tags: many of them
@pytest.mark.parametrize("tagged, new, expected", [
    # Corrected by this ingestion: the place among the equal rows decides
    ([2], [None, "b"], [1]),
    ([1], [None, "b"], [0]),
    ([1, 2], [None, "b"], [0, 1]),
    # Equal in the left-out column too: that one, in whatever order
    ([2], ["old-2", "old-1"], [0]),
    ([2], ["x", "y", "old-2"], [2]),
    ([1, 2], ["x", "old-1"], [1, 0]),
    # Another number of rows and none equal: the first, as without the column
    ([2], ["x", "y", "z"], [0]),
])
def test_equal_rows_that_differ_in_a_column_that_is_left_out(evidence_db, tagged, new, expected):
    """The same cache entry on two partitions (#256): the rows differ only
    in the times and details, which are left out."""
    old = [add_url(evidence_db, "https://a.example/", "extractor_a", last_seen_utc=f"old-{n}") for n in (1, 2)]
    for number in tagged:
        add_tag(evidence_db, f"tag-{number}", "url", old[number - 1])
    rows = ExtractorRows(evidence_db, EVIDENCE, "extractor_a", ("urls",), not_compared={"urls": ("last_seen_utc",)})
    rows.mark()
    rows.note_tagged_rows()
    rows.delete_earlier()
    ids = [add_url(evidence_db, "https://a.example/", "extractor_a", "run-2", last_seen_utc=time) for time in new]

    result = rows.carry_tags()

    assert (result.carried, result.lost) == (len(tagged), [])
    assert [tags_of(evidence_db, "url", ids[place]) for place in expected] == [[f"tag-{n}"] for n in tagged]


def test_the_new_rows_are_read_once_whatever_the_number_of_tags(evidence_db):
    old = [add_url(evidence_db, f"https://a.example/{number}", "chromium_history") for number in range(400)]
    for row_id in old[::2]:
        add_tag(evidence_db, "Relevant", "url", row_id)
    new = []
    rows = replace(
        evidence_db, "chromium_history", ["urls"],
        lambda conn: new.extend(
            add_url(conn, f"https://a.example/{number}", "chromium_history", run_id="run-2")
            for number in range(400)
        ),
    )
    statements = []
    evidence_db.set_trace_callback(statements.append)
    try:
        carried = rows.carry_tags()
    finally:
        evidence_db.set_trace_callback(None)

    assert carried.carried == 200 and carried.lost == []
    assert [tags_of(evidence_db, "url", row_id) for row_id in new[:4]] == [["Relevant"], [], ["Relevant"], []]
    reads_of_the_new_rows = [text for text in statements if 'FROM "urls"' in text]
    assert len(reads_of_the_new_rows) == 1, reads_of_the_new_rows


# ---- tags: what the log says about a removed one
def test_the_text_about_a_removed_tag_holds_no_value_and_no_long_text(evidence_db):
    long_name = "n" * 300
    first = add_cookie(evidence_db, "sid", value="value-that-is-a-session-secret")
    second = add_cookie(evidence_db, long_name, value="another-secret")
    add_tag(evidence_db, "Relevant", "cookie", first)
    add_tag(evidence_db, "Relevant", "cookie", second)

    carried = replace(evidence_db, "chromium_cookies", ["cookies"], lambda conn: None).carry_tags()

    texts = [lost.row for lost in carried.lost]
    assert len(texts) == 2
    assert "domain=a.example" in texts[0] and "name=sid" in texts[0]
    assert all("secret" not in text for text in texts)
    assert max(len(text) for text in texts) < 300


# ---- the ids of the rows
def test_a_table_that_gives_ids_out_again_is_refused(evidence_db):
    """The rows of an ingestion are those above the highest id before it.
    Without AUTOINCREMENT SQLite gives the id of a deleted row out again."""
    evidence_db.execute(
        "CREATE TABLE reused_ids (id INTEGER PRIMARY KEY, evidence_id INTEGER NOT NULL, discovered_by TEXT)"
    )

    with pytest.raises(ValueError, match="AUTOINCREMENT"):
        ExtractorRows(evidence_db, EVIDENCE, "chromium_history", ["reused_ids"])


def test_a_rollback_leaves_the_tags_on_the_old_rows(evidence_db):
    old = add_url(evidence_db, "https://a.example/", "chromium_history")
    add_tag(evidence_db, "Relevant", "url", old)
    evidence_db.commit()

    rows = replace(evidence_db, "chromium_history", ["urls"],
                   lambda conn: add_url(conn, "https://a.example/", "chromium_history"))
    rows.carry_tags()
    evidence_db.rollback()

    assert column(evidence_db, "SELECT id FROM urls") == [old]
    assert tags_of(evidence_db, "url", old) == ["Relevant"]


# ---------------------------------------------------------------- pictures
def test_a_picture_another_extractor_finds_stays_with_its_tags(evidence_db):
    image = add_image(evidence_db, "aa" * 32)
    add_find(evidence_db, image, "filesystem_images")
    add_find(evidence_db, image, "cache_simple:0")
    add_tag(evidence_db, "Relevant", "image", image)

    rows = replace(evidence_db, "cache_simple", ["image_discoveries"], lambda conn: None)
    removed, lost = rows.remove_images_no_longer_found()

    assert (removed, lost) == (0, [])
    assert column(evidence_db, "SELECT id FROM images") == [image]
    assert column(evidence_db, "SELECT discovered_by FROM image_discoveries") == ["filesystem_images"]
    assert tags_of(evidence_db, "image", image) == ["Relevant"]


def test_a_picture_found_again_keeps_its_id_and_its_tags(evidence_db):
    image = add_image(evidence_db, "aa" * 32, first_discovered_by="cache_simple")
    add_find(evidence_db, image, "cache_simple", run_id="run-1")
    add_tag(evidence_db, "Relevant", "image", image)

    rows = replace(evidence_db, "cache_simple", ["image_discoveries"],
                   lambda conn: add_find(conn, image, "cache_simple", run_id="run-2"))
    removed, lost = rows.remove_images_no_longer_found()

    assert (removed, lost) == (0, [])
    assert column(evidence_db, "SELECT run_id FROM image_discoveries") == ["run-2"]
    assert tags_of(evidence_db, "image", image) == ["Relevant"]


def test_a_picture_nobody_finds_any_more_is_removed_and_its_tags_named(evidence_db):
    gone = add_image(evidence_db, "aa" * 32, first_discovered_by="cache_simple")
    add_find(evidence_db, gone, "cache_simple")
    add_tag(evidence_db, "Relevant", "image", gone)
    kept = add_image(evidence_db, "bb" * 32, first_discovered_by="cache_simple")
    add_find(evidence_db, kept, "cache_simple")

    rows = replace(evidence_db, "cache_simple", ["image_discoveries"],
                   lambda conn: add_find(conn, kept, "cache_simple", run_id="run-2"))
    removed, lost = rows.remove_images_no_longer_found()

    assert removed == 1
    assert [(tag.tag, tag.artifact_type, tag.table) for tag in lost] == [("Relevant", "image", "images")]
    assert "aa" * 32 in lost[0].row
    assert column(evidence_db, "SELECT id FROM images") == [kept]
    assert column(evidence_db, "SELECT COUNT(*) FROM tag_associations") == [0]


def add_hash_match(conn, image_id, evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO hash_matches (evidence_id, image_id, db_name, db_md5) VALUES (?, ?, 'list', ?)",
        (evidence_id, image_id, "0" * 32),
    ).lastrowid


def test_the_hash_matches_of_a_removed_picture_are_removed_with_it(evidence_db):
    """A match points at the picture by its id; without the picture it
    would point at nothing, or later at another picture."""
    gone = add_image(evidence_db, "aa" * 32, first_discovered_by="cache_simple")
    add_find(evidence_db, gone, "cache_simple")
    add_hash_match(evidence_db, gone)
    kept = add_image(evidence_db, "bb" * 32, first_discovered_by="cache_simple")
    add_find(evidence_db, kept, "cache_simple")
    match_of_kept = add_hash_match(evidence_db, kept)

    rows = replace(evidence_db, "cache_simple", ["image_discoveries"],
                   lambda conn: add_find(conn, kept, "cache_simple", run_id="run-2"))
    removed, _lost = rows.remove_images_no_longer_found()

    assert removed == 1
    assert column(evidence_db, "SELECT id FROM hash_matches") == [match_of_kept]


def test_a_picture_the_extractor_never_found_is_not_looked_at(evidence_db):
    """A picture without any find (an import, an older case) is not this ingestion's to remove."""
    without_find = add_image(evidence_db, "cc" * 32)

    rows = replace(evidence_db, "cache_simple", ["image_discoveries"], lambda conn: None)
    removed, _lost = rows.remove_images_no_longer_found()

    assert removed == 0
    assert column(evidence_db, "SELECT id FROM images") == [without_find]


def test_remove_images_without_discovery_keeps_pictures_of_another_evidence(evidence_db):
    other = add_image(evidence_db, "dd" * 32, evidence_id=OTHER_EVIDENCE)

    removed, lost = remove_images_without_discovery(evidence_db, EVIDENCE, [other])

    assert (removed, lost) == (0, [])
    assert column(evidence_db, "SELECT id FROM images") == [other]


def test_the_count_of_written_rows_is_per_table_and_evidence(evidence_db):
    add_url(evidence_db, "https://before.example/", "chromium_history")

    def write(conn):
        add_url(conn, "https://a.example/", "chromium_history")
        add_url(conn, "https://b.example/", "chromium_history")
        add_config(conn, "homepage")

    rows = replace(evidence_db, "chromium_history", ["urls", "browser_config", "bookmarks"], write)

    assert rows.count_written() == {"urls": 2, "browser_config": 1}
    assert isinstance(evidence_db, sqlite3.Connection)


def test_a_row_without_an_extractor_gets_its_name_in_every_table_that_allows_one(evidence_db):
    """``bookmarks`` had the column before migration 0016 and its inserts can leave it
    empty; such a row had no owner and the next ingestion did not replace it (#189)."""
    def write(conn):
        for url, discovered_by in (("https://open.example/", None), ("https://named.example/", "other_name")):
            conn.execute(
                "INSERT INTO bookmarks (evidence_id, browser, url, run_id, source_path, discovered_by) "
                "VALUES (?, 'firefox', ?, 'run-1', '/places.sqlite', ?)", (EVIDENCE, url, discovered_by),
            )

    replace(evidence_db, "firefox_bookmarks", ["bookmarks"], write)

    assert [tuple(row) for row in evidence_db.execute("SELECT url, discovered_by FROM bookmarks ORDER BY id")] == [
        ("https://open.example/", "firefox_bookmarks"), ("https://named.example/", "other_name"),
    ]

    rows = replace(evidence_db, "firefox_bookmarks", ["bookmarks"], lambda conn: None)
    assert rows.deleted == {"bookmarks": 1}
