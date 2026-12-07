"""A plist the macOS Plist manifest names and that is missing is an error (#174).

``local_path`` of this manifest is relative to the ``plists`` folder of the
output folder, so the missing-file case of
``tests/extractors/test_extracted_paths_all_extractors.py`` does not find
the files it names; it is checked here.
"""
from __future__ import annotations

from tests.extractors.test_extracted_paths_all_extractors import (  # noqa: F401  (fixtures)
    MODE,
    _build,
    _ingest,
    _snapshot,
    databases,
    template_case,
)

NAME = "system_macos_plist"


def test_a_missing_plist_is_an_error_and_keeps_the_rows(tmp_path, monkeypatch, databases):
    fixture, _case_root, output_dir, extra = _build(NAME, tmp_path, monkeypatch, "relative")
    conn = databases(1)
    assert _ingest(NAME, output_dir, conn, extra).errors == []
    rows = _snapshot(conn, fixture, MODE)
    assert rows["os_indicators"]

    plists = sorted(path for path in (output_dir / "plists").rglob("*") if path.is_file())
    plists[0].unlink()
    errors = _ingest(NAME, output_dir, conn, extra).errors

    assert errors and plists[0].name in errors[0]
    assert _snapshot(conn, fixture, MODE) == rows
