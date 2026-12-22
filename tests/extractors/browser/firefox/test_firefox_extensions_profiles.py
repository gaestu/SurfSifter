"""Firefox Extensions: profiles with the same browser and name (#246).

Two profiles can have the same name: in a copied home folder, in
``Windows.old``, on two partitions, in two copies of Tor Browser. Each profile
folder gives its own rows, with the data of its own files.
"""
from __future__ import annotations

import json

import pytest

from extractors.browser.firefox.extensions import FirefoxExtensionsExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

PROFILE = "abc123.default-release"
FIRST = f"Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/{PROFILE}"
SECOND = f"Windows.old/Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/{PROFILE}"
EXT_ID = "blocker@example.com"


def _addon(ext_id=EXT_ID, *, version="1.0", active=True) -> dict:
    return {
        "id": ext_id, "type": "extension", "version": version, "active": active,
        "defaultLocale": {"name": f"Name of {ext_id}"}, "permissions": ["tabs"],
    }


class _Case:
    """Evidence with two partitions, one run of the extractor and its rows."""

    def __init__(self, tmp_path, roots, conn, context):
        self.output_dir = tmp_path / "output"
        self.roots = roots
        self.conn = conn
        self.config = {
            "evidence_id": context.evidence_id,
            "evidence_label": context.evidence_label,
            "evidence_conn": conn,
        }

    def add_profile(self, folder, addons, *, homepages=None, partition=1) -> None:
        """Write a profile; ``homepages`` (ID -> address) is its addons.json."""
        files = {"extensions.json": {"schemaVersion": 35, "addons": addons}}
        if homepages is not None:
            files["addons.json"] = {"schema": 6, "addons": [
                {"id": ext_id, "amoListingURL": url} for ext_id, url in homepages.items()
            ]}
        for name, content in files.items():
            write_file(self.roots[partition], f"{folder}/{name}", json.dumps(content).encode())
            add_to_file_list(self.conn, self.config["evidence_id"], f"/{folder}/{name}", partition)

    def extract(self) -> None:
        assert FirefoxExtensionsExtractor().run_extraction(
            PartitionFS(self.roots[1], 1, EWF_PATHS), self.output_dir, self.config, mock_callbacks()
        )

    def ingest(self):
        callbacks = mock_callbacks()
        result = FirefoxExtensionsExtractor().run_ingestion(
            self.output_dir, self.conn, self.config["evidence_id"], self.config, callbacks
        ).counts
        assert result["records"] == len(self.rows())
        callbacks.on_error.assert_not_called()
        return callbacks

    def rows(self, *columns) -> list[tuple]:
        names = ", ".join(columns or ("extension_id",))
        return sorted(tuple(row) for row in self.conn.execute(
            f"SELECT {names} FROM browser_extensions WHERE evidence_id = ?",
            (self.config["evidence_id"],),
        ))


@pytest.fixture
def case(tmp_path, monkeypatch, evidence_db, case_context):
    roots = make_partition_roots(tmp_path, count=2)
    patch_open_ewf_partition(monkeypatch, roots)
    return _Case(tmp_path, roots, evidence_db, case_context)


def test_same_extension_in_two_folders_of_one_partition(case) -> None:
    case.add_profile(FIRST, [_addon(version="1.0", active=False)])
    case.add_profile(SECOND, [_addon(version="2.0", active=True)])
    case.extract()
    callbacks = case.ingest()

    assert case.rows("source_path", "partition_index", "version", "enabled", "browser", "profile") == [
        (f"/{FIRST}/extensions.json", 1, "1.0", 0, "firefox", PROFILE),
        (f"/{SECOND}/extensions.json", 1, "2.0", 1, "firefox", PROFILE),
    ]
    assert not [text for text in logged_texts(callbacks) if "Skipping duplicate" in text]


def test_same_path_on_two_partitions(case) -> None:
    case.add_profile(FIRST, [_addon(version="1.0")], homepages={EXT_ID: "https://one.example/"}, partition=1)
    case.add_profile(FIRST, [_addon(version="1.0")], homepages={EXT_ID: "https://two.example/"}, partition=2)
    case.extract()
    case.ingest()

    assert case.rows("partition_index", "source_path", "homepage_url") == [
        (1, f"/{FIRST}/extensions.json", "https://one.example/"),
        (2, f"/{FIRST}/extensions.json", "https://two.example/"),
    ]


def test_addons_json_is_merged_with_its_own_folder_only(case) -> None:
    only_first, only_second = "first@example.com", "second@example.com"
    case.add_profile(
        FIRST, [_addon(), _addon(only_first), _addon(only_second)],
        homepages={EXT_ID: "https://one.example/", only_first: "https://only-first.example/"},
    )
    case.add_profile(
        SECOND, [_addon(), _addon(only_first), _addon(only_second)],
        homepages={EXT_ID: "https://two.example/", only_second: "https://only-second.example/"},
    )
    case.extract()
    case.ingest()

    assert case.rows("source_path", "extension_id", "homepage_url") == [
        (f"/{FIRST}/extensions.json", EXT_ID, "https://one.example/"),
        (f"/{FIRST}/extensions.json", only_first, "https://only-first.example/"),
        (f"/{FIRST}/extensions.json", only_second, None),
        (f"/{SECOND}/extensions.json", EXT_ID, "https://two.example/"),
        (f"/{SECOND}/extensions.json", only_first, None),
        (f"/{SECOND}/extensions.json", only_second, "https://only-second.example/"),
    ]


def test_a_profile_without_addons_json_takes_nothing_from_the_other(case) -> None:
    case.add_profile(FIRST, [_addon()])
    case.add_profile(SECOND, [_addon()], homepages={EXT_ID: "https://two.example/"})
    case.extract()
    case.ingest()

    assert case.rows("source_path", "homepage_url") == [
        (f"/{FIRST}/extensions.json", None),
        (f"/{SECOND}/extensions.json", "https://two.example/"),
    ]


def test_one_profile_gives_one_row_per_extension(case) -> None:
    """Both files are merged; an entry twice in one file is one row, and the log says so."""
    case.add_profile(
        FIRST, [_addon(version="1.0"), _addon(version="2.0"), _addon("other@example.com")],
        homepages={EXT_ID: "https://one.example/"},
    )
    case.extract()
    callbacks = case.ingest()

    assert case.rows("extension_id", "version", "homepage_url") == [
        (EXT_ID, "1.0", "https://one.example/"),
        ("other@example.com", "1.0", None),
    ]
    assert [text for text in logged_texts(callbacks) if "Skipping duplicate" in text] == [
        f"Skipping duplicate: Name of {EXT_ID} ({EXT_ID})"
    ]


def test_ingesting_again_gives_the_same_rows(case) -> None:
    case.add_profile(FIRST, [_addon(version="1.0")], homepages={EXT_ID: "https://one.example/"})
    case.add_profile(SECOND, [_addon(version="2.0")])
    case.add_profile(FIRST, [_addon(version="3.0")], partition=2)
    columns = ("partition_index", "source_path", "extension_id", "version", "enabled", "homepage_url")
    case.extract()
    case.ingest()
    first = case.rows(*columns)
    case.ingest()

    assert len(first) == 3
    assert case.rows(*columns) == first
