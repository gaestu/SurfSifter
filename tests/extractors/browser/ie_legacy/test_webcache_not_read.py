"""IE History, Cookies, Downloads and Cache Metadata: what of a WebCache
cannot be read is reported (#233). IE Classic History: a file that cannot be
read is one that failed.

The library that reads the ESE database is replaced by a stand-in with its
interface (``pyesedb.file``); ``WebCacheReader`` and the extractors run as
they are.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from extractors._shared.unread_parts import PartNotRead, RowsNotRead
from extractors.browser.ie_legacy import _ese_reader
from tests.extractors.reingest_fixtures.ie_legacy import FILETIME, classic_history, webcache_run
from tests.extractors.test_dirty_state_reported import DATABASE, HEADERS
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    RUN_ID,
    assert_one_line_in_every_log,
    not_read_run,
)

SOURCE = "C:/Users/alice/AppData/WebCacheV01.dat"

# extractor -> (name in the log, id and name of its container, a URL in it,
#               a column it reads, table and column of its rows)
READERS = {
    "ie_history": ("IE History", 1, "History", "Visited: alice@https://hist.example/{}",
                   "AccessedTime", "SELECT url FROM browser_history"),
    "ie_cookies": ("IE Cookies", 3, "Cookies", "https://cookie.example/{}",
                   "ExpiryTime", "SELECT path FROM cookies"),
    "ie_downloads": ("IE Downloads", 4, "iedownload", "https://dl.example/{}",
                     "ModifiedTime", "SELECT url FROM browser_downloads"),
    "ie_cache_metadata": ("IE Cache Metadata", 2, "Content", "https://cache.example/{}",
                          "FileSize", "SELECT url FROM urls"),
}
CONTAINERS = [(1, "History"), (2, "Content"), (3, "Cookies"), (4, "iedownload")]


class Unreadable(OSError):
    """A record, value or table that the library refuses."""


# ------------------------------------------------------------ the library

COLUMN_TYPES = SimpleNamespace(**{name: name for name in (
    "NULL", "BOOLEAN", "INTEGER_8BIT_UNSIGNED", "INTEGER_16BIT_SIGNED", "INTEGER_16BIT_UNSIGNED",
    "INTEGER_32BIT_SIGNED", "INTEGER_32BIT_UNSIGNED", "INTEGER_64BIT_SIGNED", "CURRENCY",
    "FLOAT_32BIT", "DOUBLE_64BIT", "DATE_TIME", "BINARY_DATA", "TEXT", "LARGE_BINARY_DATA",
    "LARGE_TEXT", "GUID",
)})


class LongValue:
    """A value that lies outside its record: the record holds its key."""

    def __init__(self, content) -> None:
        self.content = content

    def get_data_as_string(self) -> str:
        return self.content

    def get_data(self) -> bytes:
        return self.content


class _Record:
    def __init__(self, values: list) -> None:
        self.values = values

    def is_long_value(self, index: int) -> bool:
        return isinstance(self.values[index], LongValue)

    def get_value_data_as_long_value(self, index: int) -> LongValue:
        if isinstance(self.values[index].content, Exception):
            raise self.values[index].content
        return self.values[index]

    def get_value_data(self, index: int):
        value = self.values[index]
        if isinstance(value, LongValue):
            return b"\x01\x00\x00\x80"  # the key
        if isinstance(value, Exception):
            raise value
        if isinstance(value, int):
            return value.to_bytes(8, "little", signed=True)
        return value.encode() if isinstance(value, str) else value

    def get_value_data_as_string(self, index: int) -> str:
        data = self.get_value_data(index)
        return data.decode("latin-1")


class _Table:
    """``rows``: dicts, or an exception for a record that cannot be read."""

    def __init__(self, name: str, rows) -> None:
        self.name = name
        self.rows = rows
        self.columns = list(dict.fromkeys(
            key for row in rows if isinstance(row, dict) for key in row
        )) if isinstance(rows, list) else []

    @property
    def number_of_columns(self) -> int:
        if isinstance(self.rows, Exception):
            raise self.rows
        return len(self.columns)

    def get_column(self, index: int):
        name = self.columns[index]
        text = name in ("Name", "Directory", "Url", "PageTitle", "Filename", "Key")
        if name == "ResponseHeaders":
            return SimpleNamespace(name=name, type=COLUMN_TYPES.LARGE_BINARY_DATA)
        return SimpleNamespace(name=name, type=COLUMN_TYPES.TEXT if text else COLUMN_TYPES.INTEGER_64BIT_SIGNED)

    @property
    def number_of_records(self) -> int:
        return len(self.rows)

    def get_record(self, index: int) -> _Record:
        row = self.rows[index]
        if isinstance(row, Exception):
            raise row
        return _Record([row.get(name) for name in self.columns])


@pytest.fixture
def library(monkeypatch):
    """The tables of every database that is opened: name -> records, or an
    exception; the key ``open`` holds the error of opening it."""
    tables: dict = {"Containers": [
        {"ContainerId": number, "Name": name, "Directory": f"C:/{name}"} for number, name in CONTAINERS
    ]}
    for _what, number, _name, url, _column, _sql in READERS.values():
        tables[f"Container_{number}"] = [_entry(url, n) for n in (1, 2, 3)]

    class File:
        def open(self, path: str) -> None:
            # "open W": of the file whose name starts with W only
            for key in ("open", f"open {Path(path).name[0]}"):
                if key in tables:
                    raise tables[key]
            self.tables = [_Table(name, rows) for name, rows in tables.items() if not name.startswith("open")]
            self.number_of_tables = len(self.tables)

        def get_table(self, index: int) -> _Table:
            return self.tables[index]

        def close(self) -> None:
            pass

    monkeypatch.setattr(_ese_reader, "pyesedb", SimpleNamespace(file=File, column_types=COLUMN_TYPES), raising=False)
    monkeypatch.setattr(_ese_reader, "ESE_LIBRARY", "libesedb")
    monkeypatch.setattr(_ese_reader, "ESE_AVAILABLE", True)
    return tables


def _entry(url: str, number: int, **values) -> dict:
    return {"Url": url.format(number), "AccessedTime": FILETIME, "ModifiedTime": FILETIME,
            "ExpiryTime": FILETIME, "FileSize": 10, **values}


# ------------------------------------------------------------ the run

@pytest.fixture(params=list(READERS))
def reader(request, not_read_run, library, extractor_registry):  # noqa: F811
    """One of the four extractors over one WebCache; ``.container`` is the
    name of its container's table."""
    what, number, name, url, column, sql = READERS[request.param]
    run = not_read_run(type(extractor_registry.get(request.param))())
    webcache_run(run.output_dir, run_id=RUN_ID)
    run.copy = run.output_dir / "WebCacheV01.dat"
    run.copy.write_bytes(HEADERS[DATABASE]["clean"])
    run.what, run.column, run.sql = what, column, sql
    run.container, run.part = f"Container_{number}", f"Container_{number} ({name})"
    run.tables = library
    run.entry = lambda n, **values: _entry(url, n, **values)
    return run


def _stored(run) -> list:
    """The numbers of the stored records."""
    return sorted(value.rsplit("/", 1)[-1] for value in run.values(run.sql))


def test_a_webcache_that_is_read_in_full(reader) -> None:
    reader.ingest().assert_success(SOURCE)
    assert _stored(reader) == ["1", "2", "3"]


def test_a_container_without_a_record_is_a_success(reader) -> None:
    reader.tables[reader.container] = []
    reader.ingest().assert_success(SOURCE)
    assert _stored(reader) == []


def test_a_listed_container_without_a_table_is_named_and_no_error(reader) -> None:
    del reader.tables[reader.container]
    reader.ingest().assert_success(SOURCE)
    assert ("info", f"The container {reader.part} has no table: nothing to read") in reader.log.lines


def test_a_record_that_cannot_be_read_costs_only_itself(reader) -> None:
    reader.tables[reader.container][1] = Unreadable("record damaged")

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        f"{reader.part}: 1 record(s) not read, the first: Unreadable: record damaged",
    )
    assert _stored(reader) == ["1", "3"]


def test_a_record_whose_url_cannot_be_read_is_counted(reader) -> None:
    reader.tables[reader.container][1]["Url"] = Unreadable("value damaged")

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        f"{reader.part}: 1 record(s) not read, the first: Url could not be read: value damaged",
    )
    assert _stored(reader) == ["1", "3"]


def test_a_value_that_cannot_be_read_keeps_its_record(reader) -> None:
    reader.tables[reader.container][1][reader.column] = Unreadable("value damaged")

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        f"{reader.part}: 1 value(s) of kept records not read, the first: "
        f"{reader.column} could not be read: value damaged",
    )
    assert _stored(reader) == ["1", "2", "3"]


def test_a_long_url_is_read_from_where_it_lies(reader) -> None:
    """The record holds the key of a long value: stored as the URL, it was a
    text of two characters that is nowhere in the evidence."""
    entry = reader.tables[reader.container][1]
    entry["Url"] = LongValue(entry["Url"])
    reader.ingest().assert_success(SOURCE)
    assert _stored(reader) == ["1", "2", "3"]


def test_a_long_url_that_the_library_cannot_read_is_counted(reader) -> None:
    reader.tables[reader.container][1]["Url"] = LongValue(Unreadable("unsupported key"))

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        f"{reader.part}: 1 record(s) not read, the first: Url could not be read: unsupported key",
    )
    assert _stored(reader) == ["1", "3"]


def test_a_value_the_extractor_does_not_use_is_not_reported(reader) -> None:
    reader.tables[reader.container][1]["SyncCount"] = Unreadable("value damaged")
    reader.ingest().assert_success(SOURCE)
    assert _stored(reader) == ["1", "2", "3"]


def test_a_container_of_which_the_record_cannot_be_read(reader) -> None:
    """Which container it is, is not known: the readable ones are read."""
    reader.tables["Containers"].append(Unreadable("record damaged"))

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        "Containers: 1 record(s) not read, the first: Unreadable: record damaged",
    )
    assert _stored(reader) == ["1", "2", "3"]


def test_a_container_whose_name_cannot_be_read(reader) -> None:
    reader.tables["Containers"].append({"ContainerId": 9, "Name": Unreadable("value damaged")})

    reader.ingest().assert_partial(
        reader.what, SOURCE, reader.copy,
        "Containers: 1 record(s) not read, the first: Name could not be read: value damaged",
    )


def _open_error(run) -> str:
    run.tables["open"] = Unreadable("no ESE database")
    return "no ESE database"


def _no_containers(run) -> str:
    del run.tables["Containers"]
    return "the database has no table Containers"


def _containers_damaged(run) -> str:
    run.tables["Containers"] = Unreadable("page damaged")
    return "the table Containers could not be read: page damaged"


def _container_damaged(run) -> str:
    run.tables[run.container] = Unreadable("page damaged")
    return f"{run.part} not read: the table {run.container} could not be read: page damaged"


def _no_url(run) -> str:
    run.tables[run.container] = [{"AccessedTime": FILETIME}]
    return f"{run.part} not read: the table {run.container} has no column Url"


def _no_names(run) -> str:
    run.tables["Containers"] = [{"ContainerId": 1}]
    return "the table Containers has no column Name"


def _no_record(run) -> str:
    run.tables[run.container] = [{"Url": None}, Unreadable("record damaged")]
    return f"{run.part}: 1 record(s) not read, the first: Unreadable: record damaged"


@pytest.mark.parametrize("damage", [
    _open_error, _no_containers, _containers_damaged, _container_damaged, _no_url, _no_names, _no_record,
])
def test_a_webcache_of_which_nothing_can_be_read_is_an_error(reader, damage) -> None:
    note = damage(reader)

    reader.ingest()

    [error] = reader.log.errors
    assert error == f"Failed to parse {SOURCE} (copy {reader.copy.name}): {note}"
    assert f"ERROR {error}" in reader.processing_log
    assert reader.inventory == {SOURCE: ("error", note)}
    assert reader.statuses == ("partial", "partial")
    assert reader.result.counts["failed_files"] == 1
    assert _stored(reader) == []


def test_one_damaged_container_leaves_the_others(start, library) -> None:
    """IE History reads every container of the browsing history."""
    run = start("ie_history")
    library["Containers"].append({"ContainerId": 7, "Name": "MSHist012026122120261222"})
    library["Container_7"] = Unreadable("page damaged")

    run.ingest().assert_partial(
        "IE History", SOURCE, run.copy,
        "Container_7 (MSHist012026122120261222) not read: the table Container_7 could not be read: page damaged",
    )
    assert run.values("SELECT url FROM browser_history") == [f"https://hist.example/{n}" for n in (1, 2, 3)]


def test_one_damaged_webcache_among_two(reader) -> None:
    manifest = json.loads((reader.output_dir / "manifest.json").read_text())
    [entry] = manifest["files"]
    other = reader.output_dir / "Other.dat"
    other.write_bytes(HEADERS[DATABASE]["clean"])
    manifest["files"].append({**entry, "extracted_path": other.name, "logical_path": "C:/Users/bob/W.dat"})
    (reader.output_dir / "manifest.json").write_text(json.dumps(manifest))
    reader.tables["open W"] = Unreadable("no ESE database")

    reader.ingest().assert_file_failed(SOURCE, reader.copy, "no ESE database")

    assert reader.inventory["C:/Users/bob/W.dat"] == ("ok", None)
    assert _stored(reader) == ["1", "2", "3"]


@pytest.fixture
def start(not_read_run, library, extractor_registry):  # noqa: F811
    """One WebCache for the extractor named."""
    def start_run(name: str):
        run = not_read_run(type(extractor_registry.get(name))())
        webcache_run(run.output_dir, run_id=RUN_ID)
        run.copy = run.output_dir / "WebCacheV01.dat"
        run.copy.write_bytes(HEADERS[DATABASE]["clean"])
        return run
    return start_run


def test_a_value_that_is_not_known_is_not_stored_as_a_statement(start, library) -> None:
    library["Container_3"][1]["Flags"] = Unreadable("value damaged")
    run = start("ie_cookies").ingest()
    assert run.values("SELECT is_secure IS NULL AND is_httponly IS NULL FROM cookies") == [0, 0, 1]


def test_a_directory_that_cannot_be_read_is_reported_by_cache_metadata_only(start, library) -> None:
    library["Containers"][1]["Directory"] = Unreadable("value damaged")
    run = start("ie_cache_metadata")
    run.ingest().assert_partial(
        "IE Cache Metadata", SOURCE, run.copy,
        "Containers: 1 value(s) of kept records not read, the first: Directory could not be read: value damaged",
    )
    assert len(run.rows("SELECT url FROM urls")) == 3
    # The other three do not use it
    library_user = start("ie_history").ingest()
    assert library_user.run_log_warnings == [] and library_user.statuses == ("success", "success")


def test_a_size_that_sqlite_cannot_store_costs_only_itself(start, library) -> None:
    library["Container_4"][1]["ResponseHeaders"] = b"Content-Length: 99999999999999999999\r\n"
    run = start("ie_downloads").ingest()
    run.assert_success(SOURCE)
    assert run.values("SELECT total_bytes IS NULL FROM browser_downloads") == [1, 1, 1]


def test_dom_storage_reads_the_containers_it_knows(start, library) -> None:
    library["Containers"] += [{"ContainerId": 8, "Name": "DOMStore"}, {"ContainerId": 9, "Name": Unreadable("damaged")}]
    library["Container_8"] = [{"Url": "https://dom.example/", "Key": "k", "Data": 5}]
    source = start("ie_history")
    run = start("ie_dom_storage")
    run.manifest()
    source.output_dir.rename(run.output_dir.parent / "ie_webcache")

    run.ingest()

    assert run.values("SELECT key FROM local_storage") == ["k"]
    copy = run.output_dir.parent / "ie_webcache" / "WebCacheV01.dat"
    assert run.run_log_warnings == [
        f"IE DOM Storage {SOURCE} (copy {copy}): Containers: 1 record(s) not read, the first: "
        "Name could not be read: damaged"
    ]
    assert run.statuses == ("partial", "partial")


def test_a_dom_storage_value_that_cannot_be_read_is_empty_and_reported(start, library) -> None:
    library["Containers"].append({"ContainerId": 8, "Name": "DOMStore"})
    library["Container_8"] = [
        {"Url": "https://dom.example/", "Key": "k", "Data": LongValue(Unreadable("unsupported key"))},
    ]
    source = start("ie_history")
    run = start("ie_dom_storage")
    run.manifest()
    source.output_dir.rename(run.output_dir.parent / "ie_webcache")

    run.ingest()

    assert run.rows("SELECT key, value FROM local_storage") == [("k", "")]
    [warning] = run.run_log_warnings
    assert warning.endswith(
        "Container_8 (DOMStore): 1 value(s) not read, the first: Data could not be read: unsupported key"
    )
    assert run.statuses == ("partial", "partial")


def test_a_dom_storage_database_with_a_record_that_cannot_be_read_counts_as_failed(start, library) -> None:
    library["Containers"].append({"ContainerId": 8, "Name": "DOMStore"})
    library["Container_8"] = [
        {"Url": "https://dom.example/", "Key": "k", "Data": 5}, Unreadable("damaged"),
    ]
    source = start("ie_history")
    run = start("ie_dom_storage")
    run.manifest()
    source.output_dir.rename(run.output_dir.parent / "ie_webcache")

    run.ingest()

    assert run.rows("SELECT key FROM local_storage") == []
    assert run.result.counts["failed_files"] == 1
    assert run.statuses == ("error", "error")  # no row at all


def test_a_download_with_a_malformed_url_is_stored(start, library) -> None:
    library["Container_4"][1]["Url"] = "http://[x"
    run = start("ie_downloads").ingest()
    run.assert_success(SOURCE)
    assert "http://[x" in run.values("SELECT url FROM browser_downloads")


@pytest.mark.parametrize(("container_type", "sql"), [
    ("history", "SELECT url FROM browser_history"),
    ("cookies", "SELECT name FROM cookies"),
    ("dom_storage", "SELECT origin FROM local_storage"),
])
def test_an_edge_container_reports_the_values_it_could_not_read(
    not_read_run, library, extractor_registry, container_type: str, sql: str  # noqa: F811
) -> None:
    run = not_read_run(type(extractor_registry.get("edge_legacy_container"))())
    copy = run.output_dir / "container.dat"
    copy.write_bytes(HEADERS[DATABASE]["clean"])
    source = "C:/Users/alice/AppData/container.dat"
    run.manifest({"extracted_path": copy.name, "logical_path": source, "container_type": container_type,
                  "browser": "edge_legacy"})
    library.clear()
    library["Container_1"] = [
        {"Url": "https://edge.example/"}, {"Url": LongValue(Unreadable("unsupported key"))},
    ]

    run.ingest()

    assert len(run.rows(sql)) == 1
    assert run.log.errors == [
        f"Container_1 of {source} (copy {copy}): 1 value(s) not read, the first: "
        "Url could not be read: unsupported key"
    ]
    assert run.result.status == "partial"


def test_the_warning_is_one_line_in_every_log(reader) -> None:
    """The name of a container is evidence text."""
    manifest = json.loads((reader.output_dir / "manifest.json").read_text())
    manifest["files"][0]["logical_path"] = f"{SOURCE}\n{FORGED}\x1b[31m"
    (reader.output_dir / "manifest.json").write_text(json.dumps(manifest))
    reader.tables[reader.container][1] = Unreadable(f"damaged\n{FORGED}\x1b[2J")

    assert_one_line_in_every_log(reader, "1 record(s) not read")


# ------------------------------------------------------------ the reader alone

def test_without_a_counter_the_reader_is_strict(library, tmp_path: Path) -> None:
    path = tmp_path / "WebCacheV01.dat"
    path.write_bytes(b"x")
    library["Container_1"][1] = Unreadable("record damaged")
    library["Containers"].append(Unreadable("container damaged"))
    with _ese_reader.WebCacheReader(path) as webcache:
        with pytest.raises(PartNotRead) as raised:
            list(webcache.read_table("Container_1"))
        assert str(raised.value) == "record 1 of Container_1 could not be read: record damaged"
        assert raised.value.rows_read == 1
        with pytest.raises(PartNotRead, match="container damaged"):
            webcache.get_containers()
        with pytest.raises(PartNotRead, match="^the database has no table Container_99$"):
            list(webcache.read_table("Container_99"))

        rows = RowsNotRead()
        assert len(list(webcache.read_table("Container_1", unread_records=rows))) == 2
        assert (rows.count, rows.first) == (1, "Unreadable: record damaged")


# ------------------------------------------------------------ Classic History

def test_a_classic_history_that_cannot_be_read_is_an_error(
    not_read_run, extractor_registry, monkeypatch  # noqa: F811
) -> None:
    run = not_read_run(type(extractor_registry.get("ie_classic_history"))())
    classic_history(run.output_dir, monkeypatch)
    source = "C:/Users/alice/AppData/index.dat"
    read_bytes = Path.read_bytes

    def refuse(path: Path) -> bytes:
        if path.name == "index.dat":
            raise OSError("input/output error")
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", refuse)

    run.ingest().assert_file_failed(source, run.output_dir / "index.dat", "input/output error")
    assert run.rows("SELECT url FROM browser_history") == []
