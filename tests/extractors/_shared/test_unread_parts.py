"""What of one source file could not be read: the shared piece (#233)."""
from __future__ import annotations

import logging
import sqlite3
from pathlib import Path

import pytest

from extractors._shared.log_text import EVIDENCE_TEXT_LIMIT
from extractors._shared.unread_parts import (
    MAX_REASONS,
    PartNotRead,
    UnreadParts,
    column_list,
    read_all,
    read_rows,
    require_tables,
    table_columns,
)
from tests.fixtures.files_not_read import RunLog, damage_table, execute, set_text_bytes

LOGGER = logging.getLogger("surfsifter.extractors.test_unread_parts")
QUERY = "SELECT id, name FROM items"


@pytest.fixture
def database(tmp_path: Path) -> Path:
    """Table ``items`` with 300 rows on several pages, and ``other``."""
    path = tmp_path / "items.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, Name TEXT)")
    conn.execute("CREATE TABLE other (id INTEGER PRIMARY KEY)")
    conn.executemany("INSERT INTO items VALUES (?, ?)", [(i, f"name {i} " + "x" * 90) for i in range(1, 301)])
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def connect():
    connections = []

    def open_file(path: Path) -> sqlite3.Connection:
        connections.append(sqlite3.connect(f"file:{path}?mode=ro", uri=True))
        return connections[-1]

    yield open_file
    for conn in connections:
        conn.close()


def _id(row: dict) -> int:
    return row["id"]


@pytest.fixture
def unread() -> UnreadParts:
    return UnreadParts("Test", "source", "copy")


# ------------------------------------------------------------ UnreadParts

def test_nothing_unread_is_false_ok_and_reports_nothing(caplog) -> None:
    unread = UnreadParts("Test History", "Users/a/History", "/case/History")
    unread.rows("visits")  # a counter alone is no reason
    log = RunLog()

    unread.report(log, LOGGER)

    assert not unread
    assert (unread.status, unread.note, unread.reasons) == ("ok", None, [])
    assert log.lines == [] and caplog.records == []


def test_every_part_and_every_counter_is_one_reason_and_one_warning(caplog) -> None:
    unread = UnreadParts("Test History", "Users/a/History", "/case/History")
    rows = unread.rows("visits")
    rows.add(KeyError("url"))
    rows.add(ValueError("the second one is only counted"))
    unread.rows("chains", "URL(s)").add(PartNotRead("url is int, not a text"))
    unread.add("terms", PartNotRead("the file has no table terms"))
    unread.add("queries", PartNotRead("reading q stopped after 3 row(s): x", rows_read=3))
    log = RunLog()

    unread.report(log, LOGGER)

    reasons = [
        "terms not read: the file has no table terms",
        "queries not read in full: reading q stopped after 3 row(s): x",
        "visits: 2 row(s) not read, the first: KeyError: 'url'",
        "chains: 1 URL(s) not read, the first: url is int, not a text",
    ]
    assert unread.reasons == reasons
    assert unread and unread.status == "partial"
    assert unread.note == "; ".join(reasons)
    lines = [f"Test History Users/a/History (copy /case/History): {reason}" for reason in reasons]
    assert log.lines == [("warning", line) for line in lines]
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [(logging.WARNING, line) for line in lines]


def test_a_part_has_one_counter_per_unit() -> None:
    unread = UnreadParts("Test", "a", "b")

    assert unread.rows("visits") is unread.rows("visits")
    assert unread.rows("visits") is not unread.rows("visits", "value(s)")


def test_nothing_read_is_an_error_only_when_something_was_not_read(unread) -> None:
    unread.raise_if_nothing([], [])  # an empty file
    unread.rows("visits").add(TypeError("url is NULL"))
    unread.raise_if_nothing([], ["a term"])

    with pytest.raises(PartNotRead) as raised:
        unread.raise_if_nothing([], [])
    assert str(raised.value) == unread.note


def test_evidence_text_of_any_length_and_number_is_cut(unread) -> None:
    for number in range(MAX_REASONS + 7):
        unread.add(f"{number}" + "n" * 5000, PartNotRead("e" * 5000))

    assert len(unread.reasons) == MAX_REASONS + 1
    assert unread.reasons[-1] == "and 7 more part(s) not read"
    assert len(unread.reasons[0]) < 2 * EVIDENCE_TEXT_LIMIT + 20
    log = RunLog()
    unread.report(log, LOGGER)
    assert len(log.lines) == MAX_REASONS + 1


# ------------------------------------------------------------ tables

def test_require_tables_names_every_missing_table(database: Path, connect) -> None:
    conn = connect(database)
    require_tables(conn, "items", "other")

    with pytest.raises(PartNotRead) as raised:
        require_tables(conn, "a", "items", "b")

    assert str(raised.value) == "the file has no table a and no table b"


def test_require_tables_of_a_file_that_is_no_database(tmp_path: Path, connect) -> None:
    path = tmp_path / "no.db"
    path.write_bytes(b"not a database " * 100)

    with pytest.raises(PartNotRead, match="^the check for table items failed: file is not a database$"):
        require_tables(connect(path), "items")
    with pytest.raises(PartNotRead, match="^the columns of items could not be read: file is not a database$"):
        table_columns(connect(path), "items")


def test_table_columns_are_lower_case_and_empty_without_the_table(database: Path, connect) -> None:
    assert table_columns(connect(database), "items") == {"id", "name"}
    assert table_columns(connect(database), "none") == set()


def test_a_column_that_is_not_there_is_read_as_null(database: Path, connect) -> None:
    conn = connect(database)
    columns = table_columns(conn, "items")

    listed = column_list(columns, ("name", "added", "label"), of="i", older={"label": ("title", "NAME")})

    assert listed == "i.name AS name, NULL AS added, i.NAME AS label"
    rows = read_rows(conn, f"SELECT {listed} FROM items i WHERE id = 1", "items", dict)
    [row] = rows
    assert row["added"] is None and row["name"] == row["label"] and row["name"].startswith("name 1 ")
    # The name of today is taken before an older one
    assert column_list({"new", "old"}, ("new",), older={"new": ("old",)}) == "new AS new"


def test_a_column_name_that_is_not_utf8_costs_nothing(database: Path, connect) -> None:
    execute(database, "ALTER TABLE items ADD COLUMN zzzz TEXT")
    database.write_bytes(database.read_bytes().replace(b"zzzz", b"z\xff\xffz"))

    assert table_columns(connect(database), "items") == {"id", "name"}


# ------------------------------------------------------------ rows

def test_an_empty_table_gives_no_row_and_raises_nothing(database: Path, connect) -> None:
    assert list(read_rows(connect(database), "SELECT id FROM other", "other", _id)) == []


@pytest.mark.parametrize("strict", [True, False])
def test_a_query_that_fails_raises_also_when_rows_are_counted(database: Path, connect, unread, strict) -> None:
    with pytest.raises(PartNotRead) as raised:
        list(read_rows(connect(database), "SELECT no_such FROM items", "items", _id,
                       unread=None if strict else unread, part="items"))

    assert str(raised.value) == "the query on items failed: no such column: no_such"
    assert raised.value.rows_read == 0


def test_a_damaged_table_raises(database: Path, connect) -> None:
    damage_table(database, "items")

    with pytest.raises(PartNotRead, match="^the query on items failed: database disk image is malformed$"):
        list(read_rows(connect(database), QUERY, "items", _id))


def _damage_last_leaf(path: Path) -> None:
    """Overwrite the page with the last rows of ``items``."""
    data = path.read_bytes()
    page = data.rindex(b"name 300 ") // 4096
    with open(path, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)


@pytest.mark.parametrize("order_by", ["", "id", "Name DESC"])
def test_reading_that_stops_hands_over_the_rows_before(database: Path, connect, unread, order_by: str) -> None:
    """Also with an order that SQLite makes by reading the whole table first."""
    _damage_last_leaf(database)
    read = []

    with pytest.raises(PartNotRead) as raised:
        for row_id in read_rows(connect(database), QUERY, "items", _id, order_by=order_by, unread=unread, part="items"):
            read.append(row_id)

    assert 0 < len(read) < 300 and read == list(range(1, len(read) + 1))
    assert raised.value.rows_read == len(read)
    assert str(raised.value) == (
        f"reading items stopped after {len(read)} row(s): database disk image is malformed"
    )


def test_a_damaged_index_costs_no_row_of_the_table(database: Path, connect, unread) -> None:
    """The sorted read follows the index and stops; the rest comes from the
    table, each row once, also those that are equal or cannot be used."""
    execute(database, "INSERT INTO items VALUES (301, 'name 300 again'), (302, NULL), (303, X'00');"
                      "CREATE INDEX by_name ON items (Name)")
    # The index was made last: its leaf pages are the last pages of the file
    size = database.stat().st_size
    with open(database, "r+b") as handle:
        handle.seek(size - 4096)
        handle.write(b"\xff" * 4096)
    query = "SELECT name, id > 0 AS one FROM items INDEXED BY by_name"
    with pytest.raises(sqlite3.DatabaseError):
        connect(database).execute(query + " ORDER BY name").fetchall()

    read = list(read_rows(
        connect(database), "SELECT name, id > 0 AS one FROM items", "items", lambda row: row["name"],
        order_by="name", texts=("name",), unread=unread, part="items",
    ))

    assert len(read) == 302 and len(set(read)) == 302
    assert unread.reasons == ["items: 1 row(s) not read, the first: TypeError: name is bytes, not a text"]


def test_rows_come_in_the_order_asked_for(database: Path, connect) -> None:
    assert list(read_rows(connect(database), QUERY, "items", _id, order_by="id DESC"))[:2] == [300, 299]


def test_rows_that_are_left_out_are_not_rows_read(database: Path, connect, unread) -> None:
    """All rows before the error are left out: the part gave nothing."""
    _damage_last_leaf(database)

    def refuse(row: dict) -> int:
        raise TypeError("no")

    with pytest.raises(PartNotRead) as raised:
        list(read_rows(connect(database), QUERY, "items", refuse, unread=unread, part="items"))
    unread.add("items", raised.value)

    assert raised.value.rows_read == 0
    assert unread.reasons[0].startswith("items not read: reading items stopped after ")


def test_a_text_that_is_not_utf8_costs_only_its_row(database: Path, connect, unread) -> None:
    set_text_bytes(database, "items", "Name", b"caf\xe9", 2)
    conn = connect(database)

    read = list(read_rows(conn, QUERY + " LIMIT 4", "items", _id, unread=unread, part="items"))

    assert read == [1, 3, 4]
    assert unread.reasons == [
        "items: 1 row(s) not read, the first: ValueError: the text of name is not valid UTF-8"
    ]
    assert conn.text_factory is str


@pytest.mark.parametrize(("value", "reason"), [
    ("CAST(X'636166E9' AS TEXT)", "ValueError: the text of name is not valid UTF-8"),
    ("X'0001'", "TypeError: name is bytes, not a text"),
])
def test_a_side_value_that_cannot_be_used_keeps_its_row(database: Path, connect, unread, value, reason) -> None:
    execute(database, f"UPDATE items SET Name = {value} WHERE id = 2")
    query = "SELECT id, name FROM items WHERE id < 4"
    options = {"unread": unread, "part": "items"}

    read = list(read_rows(connect(database), query, "items", dict, side_texts=("name",), **options))
    assert [row["name"] is None for row in read] == [False, True, False]
    assert unread.reasons == [f"items: 1 value(s) of kept row(s) not read, the first: {reason}"]

    # The same column as one the row needs, and without a counter
    assert len(list(read_rows(connect(database), query, "items", dict, texts=("name",), **options))) == 2
    with pytest.raises(PartNotRead, match="^a row of items could not be read: "):
        list(read_rows(connect(database), query, "items", dict, side_texts=("name",)))


@pytest.mark.parametrize(("value", "reason"), [
    ("yesterday", "TypeError: id_number is str, not a number"),
    (b"\x01", "TypeError: id_number is bytes, not a number"),
])
def test_a_side_number_that_cannot_be_used_keeps_its_row(
    database: Path, connect, unread, value, reason: str
) -> None:
    conn = sqlite3.connect(database)
    conn.execute("ALTER TABLE other ADD COLUMN id_number")
    conn.executemany("INSERT INTO other VALUES (?, ?)", [(1, 7), (2, value), (3, None), (4, 1.5)])
    conn.commit()
    conn.close()
    query, conn = "SELECT id, id_number FROM other", connect(database)

    rows = list(read_rows(conn, query, "other", dict, side_numbers=("id_number",), unread=unread, part="others"))

    assert [row["id_number"] for row in rows] == [7, None, None, 1.5]
    assert unread.reasons == [f"others: 1 value(s) of kept row(s) not read, the first: {reason}"]
    with pytest.raises(PartNotRead):
        list(read_rows(conn, query, "other", dict, side_numbers=("id_number",)))


@pytest.mark.parametrize(("kind", "values", "kept", "first"), [
    ("side_values", ["a", 1, None, b"\x01", b"\xe9"], ["a", 1, None, None, None],
     "TypeError: other_value is bytes, not a text or a number"),
    ("side_blobs", [b"\x01", None, "a", 1, b"\xe9"], [b"\x01", None, None, None, None],
     "TypeError: other_value is str, not a blob"),
])
def test_side_values_and_side_blobs(database: Path, connect, unread, kind, values, kept, first) -> None:
    """The last value is stored as a text that is not UTF-8."""
    conn = sqlite3.connect(database)
    conn.execute("ALTER TABLE other ADD COLUMN other_value")
    conn.executemany("INSERT INTO other VALUES (?, ?)", enumerate(values, start=1))
    conn.execute("UPDATE other SET other_value = CAST(other_value AS TEXT) WHERE id = 5")
    conn.commit()
    conn.close()
    query, conn = "SELECT id, other_value FROM other", connect(database)

    rows = list(read_rows(conn, query, "other", dict, unread=unread, part="others", **{kind: ("other_value",)}))

    assert [row["other_value"] for row in rows] == kept
    count = sum(value is not None for value in values) - sum(value is not None for value in kept)
    assert unread.reasons == [f"others: {count} value(s) of kept row(s) not read, the first: {first}"]


def test_read_all_keeps_the_records_before_the_error(unread) -> None:
    def records():
        yield 1
        yield 2
        raise PartNotRead("reading items stopped after 2 row(s): x", rows_read=2)

    assert read_all(records(), "items", unread) == [1, 2]
    assert unread.reasons == ["items not read in full: reading items stopped after 2 row(s): x"]
    with pytest.raises(PartNotRead):
        read_all(records(), "items", None)


def test_the_connection_is_as_before_between_two_rows(database: Path, connect) -> None:
    conn = connect(database)
    for _row in read_rows(conn, QUERY + " LIMIT 2", "items", _id):
        assert conn.text_factory is str
        assert conn.row_factory is None


def test_a_row_that_convert_refuses_is_counted_or_raised(database: Path, connect, unread) -> None:
    def refuse_two(row: dict) -> int:
        if row["id"] == 2:
            raise TypeError("two")
        return row["id"]

    query = QUERY + " LIMIT 3"
    assert list(read_rows(connect(database), query, "items", refuse_two, unread=unread, part="items")) == [1, 3]
    assert unread.reasons == ["items: 1 row(s) not read, the first: TypeError: two"]

    with pytest.raises(PartNotRead) as raised:
        list(read_rows(connect(database), query, "items", refuse_two))
    assert str(raised.value) == "a row of items could not be read: TypeError: two"
    assert raised.value.rows_read == 1


def test_a_reader_that_ends_early_raises_nothing(database: Path, connect) -> None:
    rows = read_rows(connect(database), QUERY, "items", _id)
    assert next(rows) == 1
    rows.close()
