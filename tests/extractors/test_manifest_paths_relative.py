"""No manifest of an extractor holds a path of the case folder (#174).

Every extractor that copies files from the evidence is run on directory
evidence (the cases of ``test_directory_evidence_partitions``, with the file
list made by the folder walk). Its manifest must name the copies relative to
its output folder: no value may hold the path of the output folders. The path
of the evidence source (``e01_context``) is provenance and lies outside, so
it is not affected.

A registered extractor that is not run here is listed in ``NOT_RUN_HERE``
with the reason, and where its manifest paths are checked instead.
"""
from __future__ import annotations

from typing import Iterator, Tuple

import pytest

from tests.extractors.test_directory_evidence_partitions import (  # noqa: F401  (fixtures)
    CASES,
    JUMP_LISTS,
    Case,
    directory,
    evidence_conn,
    run_extractor,
    walk_folder,
    write_case_files,
)

FIREFOX = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default-release"

# Extractors that copy files and have no case in the partition test
EXTRA_CASES = [
    Case("firefox_transport_security", [f"{FIREFOX}/SiteSecurityServiceState.txt"], ["firefox"]),
]

ALL_CASES = CASES + [JUMP_LISTS] + EXTRA_CASES

# Registered extractors that are not run here, and why
NOT_RUN_HERE = {
    "ie_cache_metadata": "ingestion only; the WebCache extractor (ie_webcache) copies its files",
    "ie_cookies": "ingestion only; the WebCache extractor (ie_webcache) copies its files",
    "ie_downloads": "ingestion only; the WebCache extractor (ie_webcache) copies its files",
    "ie_history": "ingestion only; the WebCache extractor (ie_webcache) copies its files",
    "file_list": "copies no file; the manifest of its folder walk is checked in every run here",
    "filesystem_images": "needs a file system image; manifest paths: tests/extractors/media",
    "bulk_extractor": "runs an external tool; manifest paths: tests/extractors/carvers",
    "browser_carver": "runs an external tool; manifest paths: tests/extractors/carvers",
    "foremost_carver": "runs an external tool; manifest paths: tests/extractors/carvers",
    "scalpel": "runs an external tool; manifest paths: tests/extractors/carvers",
    "swiftbeaver": "runs an external tool; manifest paths: tests/extractors/carvers",
}


def _strings(node, where: str = "") -> Iterator[Tuple[str, str]]:
    if isinstance(node, dict):
        for key, value in node.items():
            yield from _strings(value, f"{where}.{key}")
    elif isinstance(node, list):
        for value in node:
            yield from _strings(value, f"{where}[]")
    elif isinstance(node, str):
        yield where, node


def test_every_registered_extractor_is_run_or_has_a_reason(extractor_registry_names):
    run = {case.name for case in ALL_CASES}
    assert sorted(set(extractor_registry_names) - run - set(NOT_RUN_HERE)) == []
    assert sorted(run & set(NOT_RUN_HERE)) == []
    assert sorted(set(NOT_RUN_HERE) - set(extractor_registry_names)) == []


@pytest.mark.parametrize("case", ALL_CASES, ids=[case.name for case in ALL_CASES])
def test_the_manifest_holds_no_path_of_the_case_folder(
    case, tmp_path, evidence_conn, directory, walk_folder, run_extractor
):
    write_case_files(directory.root, case, "the directory")
    walk = walk_folder(directory)

    run = run_extractor(case, directory)

    assert run.copied, f"{case.name} copied nothing; notes: {run.manifest.get('notes')}"
    output_root = str(tmp_path / "output")
    absolute = [
        f"{where}: {value}"
        for manifest in (walk, run.manifest)
        for where, value in _strings(manifest)
        if output_root in value
    ]
    assert absolute == []
