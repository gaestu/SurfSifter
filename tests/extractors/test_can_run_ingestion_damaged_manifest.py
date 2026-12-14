"""``can_run_ingestion`` answers for a damaged ``manifest.json`` and does not raise (issue #214).

A manifest that cannot be read (empty, cut off, not JSON, not UTF-8, nested
too deeply) or that is JSON but not an object only comes from a damaged case
folder. ``can_run_ingestion`` is called outside every ``try`` by **Run All**
and the case-wide run (``ExtractAndIngestWorker._run_single_ingestion``) and
by **Ingest Results**. In **Run All** and the case-wide run an exception
there ended the whole batch; in **Ingest Results** it ended the click without
a message. Firefox Cache and five Safari extractors used a manifest that is
not an object as a dict; they now answer "cannot be ingested" with a text
that names the file.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from tests.conftest import _build_extractor_registry

RUN_FOLDER = "20261201T090000_abcd1234"

DAMAGED = {
    "empty": b"",
    "cut off": b'{"status": "ok", "fi',
    "not JSON": b"{not json",
    "not UTF-8": b'{"status": "\xff"}',
    "nested too deeply": b"[" * 100000 + b"]" * 100000,
}
NOT_AN_OBJECT = {"array": b"[]", "string": b'"x"', "number": b"3", "boolean": b"true", "null": b"null"}

# The extractors whose can_run_ingestion reads the manifest and used one that
# is not an object as a dict
GUARDED = ["cache_firefox", "safari_cache", "safari_extensions", "safari_favicons",
           "safari_reading_list", "safari_top_sites"]

EXTRACTORS = sorted(e.metadata.name for e in _build_extractor_registry().get_all())


def _write_both_layouts(output_dir: Path, content: bytes) -> None:
    """The damaged manifest at the top of the output folder and in a run folder."""
    (output_dir / RUN_FOLDER).mkdir(parents=True)
    (output_dir / "manifest.json").write_bytes(content)
    (output_dir / RUN_FOLDER / "manifest.json").write_bytes(content)


@pytest.mark.parametrize("content", [*DAMAGED.values(), *NOT_AN_OBJECT.values()],
                         ids=[*DAMAGED, *NOT_AN_OBJECT])
@pytest.mark.parametrize("name", EXTRACTORS)
def test_no_extractor_raises_for_a_damaged_manifest(name, content, extractor_registry, tmp_path):
    extractor = extractor_registry.get(name)
    _write_both_layouts(tmp_path, content)

    can_run, reason = extractor.can_run_ingestion(tmp_path)

    assert isinstance(can_run, bool)
    assert isinstance(reason, str)
    if not can_run:
        assert reason


@pytest.mark.parametrize("content", NOT_AN_OBJECT.values(), ids=NOT_AN_OBJECT.keys())
@pytest.mark.parametrize("name", GUARDED)
def test_a_manifest_that_is_not_an_object_cannot_be_ingested(name, content, extractor_registry, tmp_path):
    extractor = extractor_registry.get(name)
    (tmp_path / RUN_FOLDER).mkdir()
    (tmp_path / RUN_FOLDER / "manifest.json").write_bytes(content)

    can_run, reason = extractor.can_run_ingestion(tmp_path)

    assert can_run is False
    assert f"{RUN_FOLDER}/manifest.json is not a JSON object" in reason


@pytest.mark.parametrize("name", [n for n in GUARDED if n != "cache_firefox"])
def test_safari_names_a_manifest_in_the_output_folder(name, extractor_registry, tmp_path):
    """Without a run folder the Safari extractors take output_dir/manifest.json."""
    extractor = extractor_registry.get(name)
    (tmp_path / "manifest.json").write_bytes(b"[]")

    assert extractor.can_run_ingestion(tmp_path) == (
        False, "Manifest manifest.json is not a JSON object - re-run extraction"
    )


@pytest.mark.parametrize("content", DAMAGED.values(), ids=DAMAGED.keys())
def test_firefox_cache_cannot_ingest_a_manifest_that_cannot_be_read(content, extractor_registry, tmp_path):
    """Also a manifest that is not UTF-8 or nested too deeply, which raised before."""
    extractor = extractor_registry.get("cache_firefox")
    (tmp_path / "20261201_090000").mkdir()
    (tmp_path / "20261201_090000" / "manifest.json").write_bytes(content)

    can_run, reason = extractor.can_run_ingestion(tmp_path)

    assert can_run is False
    assert reason.startswith("Cannot read manifest 20261201_090000/manifest.json: ")


@pytest.mark.parametrize("name", ["cache_simple", "chromium_sessions"])
def test_chromium_passes_a_manifest_nested_too_deeply_on_as_other_unreadable_ones(
    name, extractor_registry, tmp_path
):
    """As for an empty manifest: the ingestion ends with the error of the read."""
    extractor = extractor_registry.get(name)
    _write_both_layouts(tmp_path / "deep", DAMAGED["nested too deeply"])
    _write_both_layouts(tmp_path / "empty", DAMAGED["empty"])

    assert extractor.can_run_ingestion(tmp_path / "deep") == extractor.can_run_ingestion(tmp_path / "empty")
