"""Every extractor hands the file list row of a file to the read (issue #227).

A file of the file list is read by the metadata address of its row where the
entry there is proven to be the listed file
(``extractors._shared.listed_file_read``). That only works if the extractor
carries the address and the size of the row from its discovery to its read:
one that drops them on the way reads every file by its path, silently, and
two names that differ only in case give one content again.

Each extractor of the harness of ``test_directory_evidence_partitions`` is
run whole against a real evidence database whose rows are as ``fls`` writes
them. The stand-in for the partition records what the extractor handed in
with each read; it must be the address and the size of the row of that path.
"""
from __future__ import annotations

import pytest

from tests.extractors.test_directory_evidence_partitions import (  # noqa: F401  (fixtures)
    CASES,
    JUMP_LISTS,
    Case,
    evidence_conn,
    file_content,
    run_extractor,
    write_case_files,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    patch_open_ewf_partition,
)

# These find their files by a walk of the partition below a folder that the
# file list gave, so there is no row at the read: the files are read by
# their path, through the same helper.
READ_WITHOUT_A_ROW = {
    "cache_simple",
    "chromium_browser_storage",
    "chromium_extensions",
}

# Embedded Artifacts copies only debug.log; the other two files of its case
# make the folder an embedded root and are not read.
NOT_READ = {
    "chromium_embedded_artifacts": {
        "ProgramData/MyApp/cache/Cookies",
        "ProgramData/MyApp/cache/History",
    },
}

ALL_CASES = CASES + [JUMP_LISTS]
WITH_A_ROW = [case for case in ALL_CASES if case.name not in READ_WITHOUT_A_ROW]
WITHOUT_A_ROW = [case for case in ALL_CASES if case.name in READ_WITHOUT_A_ROW]


def list_case_files_as_fls(conn, evidence_id: int, case: Case, partition_index: int) -> dict:
    """Rows as ``fls`` writes them; returns path -> (metadata address, size)."""
    rows = {}
    for number, rel_path in enumerate(case.paths):
        address = 1000 + number
        size = len(file_content(rel_path, "partition 1"))
        add_to_file_list(
            conn, evidence_id, rel_path, partition_index,
            inode=f"{address}-128-2", import_source="fls", size_bytes=size,
        )
        rows[rel_path] = (address, size)
    return rows


def run_on_listed_partition(case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor):
    """Run the extractor on partition 1; returns the rows and, per path, what
    was handed in with its reads."""
    reads: list = []

    class Recorded(PartitionFS):
        """Every handle of the partition records into one list: an extractor
        can open the partition more than once (one handle per worker)."""

        def open_listed_for_stream(self, path, *, metadata_address=None, size=None, chunk_size=65536):
            reads.append((path, metadata_address, size))
            return super().open_listed_for_stream(
                path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
            )

    if case.name == "cache_firefox":
        # With icat, Firefox Cache reads a file by its metadata address
        # itself (#120). Without it, the files are read through the helper.
        monkeypatch.setattr("extractors.browser.firefox.cache.extractor.icat_available", lambda: False)
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[1], case, "partition 1")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=Recorded)
    rows = list_case_files_as_fls(evidence_conn, case_context.evidence_id, case, 1)

    run = run_extractor(case, Recorded(roots[1], 1, EWF_PATHS))

    handed_in: dict = {}
    for path, address, size in reads:
        handed_in.setdefault(path.strip("/"), set()).add((address, size))
    return run, rows, handed_in


def test_the_cases_read_without_a_row_are_known():
    assert READ_WITHOUT_A_ROW <= {case.name for case in ALL_CASES}


@pytest.mark.parametrize("case", WITH_A_ROW, ids=[case.name for case in WITH_A_ROW])
def test_every_listed_file_is_read_with_its_row(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    run, rows, handed_in = run_on_listed_partition(
        case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
    )

    assert run.copied, f"{case.name} copied nothing; notes: {run.manifest.get('notes')}"
    for path, row in rows.items():
        if path in NOT_READ.get(case.name, ()):
            assert path not in handed_in
            continue
        assert handed_in.get(path) == {row}, (
            f"{case.name} read {path} with {handed_in.get(path)}, its row is {row}"
        )


@pytest.mark.parametrize("case", WITHOUT_A_ROW, ids=[case.name for case in WITHOUT_A_ROW])
def test_a_file_found_by_a_walk_is_read_through_the_helper_without_a_row(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """Read through the helper (so the read is recorded here at all), with
    no address and no size. When one of these extractors gets the row to its
    read, it moves to the test above."""
    run, rows, handed_in = run_on_listed_partition(
        case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
    )

    assert run.copied, f"{case.name} copied nothing; notes: {run.manifest.get('notes')}"
    read = {path: handed_in[path] for path in rows if path in handed_in}
    assert read, f"{case.name} read none of its listed files through the helper"
    assert all(values == {(None, None)} for values in read.values()), read
