"""Output of a run that ended with error or cancelled is not used (issue #96).

``extractors._shared.output_reuse`` holds the rule: the output of a run whose
manifest says ``error`` or ``cancelled`` is not reused by Run All and not
ingested; every other ending keeps its behaviour. The callers (worker and
Extraction tab) are tested in ``tests/app/services/test_extract_ingest_unusable_output.py``
and ``tests/gui/app/test_extraction_tab_unusable_output.py``.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from extractors._shared.output_reuse import (
    NOT_REUSED_STATUSES,
    ReuseDecision,
    check_failed_message,
    has_reusable_output,
    last_run_manifest,
    output_reuse_decision,
    last_run_notes,
    not_reused_message,
    last_run_status,
    CancelledMark,
    mark_run_cancelled,
    unusable_output_message,
    unusable_run_status,
)
from tests.conftest import _build_extractor_registry


def write_manifest(folder: Path, status=None, **extra) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    manifest = dict(extra)
    if status is not None:
        manifest["status"] = status
    path = folder / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path


class _Extractor:
    def __init__(self, existing: bool) -> None:
        self.existing = existing

    def has_existing_output(self, output_dir):  # noqa: ARG002
        return self.existing


# ---------------------------------------------------------------------------
# Status of the last run
# ---------------------------------------------------------------------------

def test_not_reused_statuses():
    assert NOT_REUSED_STATUSES == {"error", "cancelled"}


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_error_and_cancelled_are_unusable(tmp_path, status):
    write_manifest(tmp_path, status)

    assert last_run_status(tmp_path) == status
    assert unusable_run_status(tmp_path) == status


@pytest.mark.parametrize("status", ["ok", "partial", "skipped", "no_artifacts", None])
def test_other_endings_are_usable(tmp_path, status):
    write_manifest(tmp_path, status)

    assert last_run_status(tmp_path) == status
    assert unusable_run_status(tmp_path) is None


def test_no_manifest(tmp_path):
    assert last_run_manifest(tmp_path) is None
    assert last_run_status(tmp_path) is None
    assert unusable_run_status(tmp_path) is None
    assert unusable_run_status(tmp_path / "missing") is None


@pytest.mark.parametrize("content", ["{not json", "[1, 2]", '{"status": 3}', ""])
def test_unreadable_manifest_behaves_as_before(tmp_path, content):
    """A manifest that cannot be read is not taken for an error run."""
    (tmp_path / "manifest.json").write_text(content)

    assert last_run_status(tmp_path) is None
    assert unusable_run_status(tmp_path) is None


def test_partial_manifest_of_a_resumable_run_is_not_a_run_manifest(tmp_path):
    """Chromium Cache resumes from manifest.partial.json; it is not looked at."""
    run_dir = tmp_path / "20261201T100000_abcd1234"
    run_dir.mkdir()
    (run_dir / "manifest.partial.json").write_text(json.dumps({"status": "in_progress"}))

    assert last_run_manifest(tmp_path) is None
    assert unusable_run_status(tmp_path) is None


def test_run_folders_use_the_last_run_by_name(tmp_path):
    """Safari and the cache extractors keep one folder per run, named by run id."""
    write_manifest(tmp_path / "20261130T090000_aaaa0000", "ok")
    last = write_manifest(tmp_path / "20261201T090000_bbbb0000", "error")

    assert last_run_manifest(tmp_path) == last
    assert unusable_run_status(tmp_path) == "error"

    write_manifest(tmp_path / "20261201T100000_cccc0000", "partial")
    assert unusable_run_status(tmp_path) is None


def test_firefox_cache_run_folder_name(tmp_path):
    write_manifest(tmp_path / "20261201_090000", "cancelled")

    assert unusable_run_status(tmp_path) == "cancelled"


def test_subfolder_that_is_not_a_run_folder_is_ignored(tmp_path):
    """A copied file named manifest.json is not the manifest of a run."""
    write_manifest(tmp_path / "copied_extension", "error")

    assert last_run_manifest(tmp_path) is None
    assert unusable_run_status(tmp_path) is None


def test_deeply_nested_manifest_is_unreadable(tmp_path):
    (tmp_path / "manifest.json").write_text("[" * 100000 + "]" * 100000)

    assert last_run_status(tmp_path) is None


def test_manifest_in_the_output_folder_comes_first(tmp_path):
    top = write_manifest(tmp_path, "ok")
    # For example a copied artifact folder with a file of the same name
    write_manifest(tmp_path / "copied", "cancelled")

    assert last_run_manifest(tmp_path) == top
    assert unusable_run_status(tmp_path) is None


# ---------------------------------------------------------------------------
# Reusable output
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "existing, status, reusable",
    [
        (True, "ok", True),
        (True, "partial", True),
        (True, "skipped", True),
        (True, None, True),
        (True, "error", False),
        (True, "cancelled", False),
        (False, "ok", False),
        (False, "error", False),
    ],
)
def test_has_reusable_output(tmp_path, existing, status, reusable):
    write_manifest(tmp_path, status)

    assert has_reusable_output(_Extractor(existing), tmp_path) is reusable


def test_has_reusable_output_passes_exceptions_on(tmp_path):
    class Broken:
        def has_existing_output(self, output_dir):  # noqa: ARG002
            raise OSError("permission denied")

    with pytest.raises(OSError):
        has_reusable_output(Broken(), tmp_path)


# ---------------------------------------------------------------------------
# The check of Run All and the case-wide run (#191)
# ---------------------------------------------------------------------------

def not_reused(detail: str) -> str:
    return f"Output of the last run was not reused ({detail})"


@pytest.mark.parametrize("status", ["ok", "partial", "skipped", None])
@pytest.mark.parametrize("folder", ["", "20261201T090000_ab", "20261201_090000"])
def test_decision_reuses_the_last_run_in_the_output_folder_or_a_run_folder(tmp_path, folder, status):
    write_manifest(tmp_path / folder if folder else tmp_path, status)

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(True)


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_decision_names_an_error_or_cancelled_run(tmp_path, status):
    write_manifest(tmp_path / "20261201T090000_ab", status, run_id="20261201T090000_ab", files=[])

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False, not_reused(f"status: {status}, run_id: 20261201T090000_ab, 0 files")
    )


def test_decision_status_comes_before_the_other_reasons(tmp_path):
    """A cancelled run without a run manifest gets one in the output folder (#177)."""
    write_manifest(tmp_path / "20261201T090000_ab", "ok")
    write_manifest(tmp_path, "cancelled")

    decision = output_reuse_decision(_Extractor(True), tmp_path)

    assert decision.reuse is False
    assert decision.reason == not_reused("status: cancelled")


def test_decision_without_a_manifest(tmp_path):
    (tmp_path / "20261201T090000_ab").mkdir()
    (tmp_path / "20261201T090000_ab" / "manifest.partial.json").write_text("{}")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False, not_reused("no manifest.json of a run was found")
    )


def test_decision_with_a_later_run_folder_without_manifest(tmp_path):
    write_manifest(tmp_path / "20261201T090000_ab", "ok")
    (tmp_path / "20261202T090000_cd").mkdir()
    # A file named like a run folder is not a run
    (tmp_path / "20261203T090000_ef").write_text("")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False, not_reused("the folder named by a run id that sorts last, 20261202T090000_cd, has no manifest.json")
    )


def test_decision_ignores_an_earlier_run_folder_without_manifest(tmp_path):
    (tmp_path / "20261130T090000_ab").mkdir()
    write_manifest(tmp_path / "20261201T090000_cd", "ok")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(True)


def test_decision_with_a_manifest_in_the_output_folder_and_a_run_folder(tmp_path):
    write_manifest(tmp_path, "ok")
    write_manifest(tmp_path / "20261201T090000_ab", "ok")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False,
        not_reused("more than one manifest.json may be the last run's: "
                   "manifest.json and 20261201T090000_ab/manifest.json"),
    )


def test_decision_with_a_manifest_in_the_output_folder_and_a_copied_folder(tmp_path):
    """A copied folder that is not a run folder does not count (as for last_run_manifest)."""
    write_manifest(tmp_path, "ok")
    write_manifest(tmp_path / "copied_extension", "ok")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(True)


def test_decision_with_a_later_subfolder_manifest(tmp_path):
    write_manifest(tmp_path / "20261201T090000_ab", "ok")
    write_manifest(tmp_path / "other", "ok")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False,
        not_reused("more than one manifest.json may be the last run's: "
                   "20261201T090000_ab/manifest.json and other/manifest.json"),
    )


def test_decision_when_the_extractor_reports_no_output(tmp_path):
    write_manifest(tmp_path, "ok")

    assert output_reuse_decision(_Extractor(False), tmp_path) == ReuseDecision(
        False, not_reused("the extractor reports no output it can reuse"), level="info"
    )


# A manifest.json that cannot be read (#214): the bytes, and the start of the
# error that reading or parsing it gives
UNREADABLE_MANIFESTS = {
    "empty": (b"", "JSONDecodeError: Expecting value: line 1 column 1 (char 0)"),
    "cut off": (b'{"status": "ok", "fi', "JSONDecodeError: Unterminated string starting at"),
    "not JSON": (b"{not json", "JSONDecodeError: Expecting property name enclosed in double quotes"),
    "not UTF-8": (b'{"status": "\xff"}', "UnicodeDecodeError: 'utf-8' codec can't decode byte 0xff"),
    "nested too deeply": (b"[" * 100000 + b"]" * 100000, "RecursionError: maximum recursion depth exceeded"),
}

# JSON that is not an object, and what the line says it holds
NOT_AN_OBJECT = {
    "[]": "a JSON array",
    "[1, 2]": "a JSON array",
    '"x"': "a JSON string",
    "3": "a JSON number",
    "1.5": "a JSON number",
    "true": "a JSON boolean",
    "null": "JSON null",
}

# The manifest at the top of the output folder, and in a run folder
LAYOUTS = {"output folder": "", "run folder": "20261201T090000_ab"}


def _manifest_at(output_dir: Path, folder: str) -> Path:
    directory = output_dir / folder if folder else output_dir
    directory.mkdir(parents=True, exist_ok=True)
    return directory / "manifest.json"


def _named(folder: str) -> str:
    return f"{folder}/manifest.json" if folder else "manifest.json"


@pytest.mark.parametrize("folder", LAYOUTS.values(), ids=LAYOUTS.keys())
@pytest.mark.parametrize("kind", UNREADABLE_MANIFESTS)
def test_decision_with_a_manifest_that_cannot_be_read(tmp_path, kind, folder):
    """A reason of its own, not "no manifest" and not a manifest without a status (#214)."""
    content, error = UNREADABLE_MANIFESTS[kind]
    _manifest_at(tmp_path, folder).write_bytes(content)

    decision = output_reuse_decision(_Extractor(True), tmp_path)

    assert decision.reuse is False
    assert decision.level == "warning"
    start = not_reused(f"the manifest.json of the last run could not be read: {_named(folder)}, {error}")
    assert decision.reason.startswith(start[:-1]), decision.reason
    assert decision.reason.endswith(")")
    assert "\n" not in decision.reason


def test_decision_with_an_empty_manifest_is_the_line_of_the_issue(tmp_path):
    _manifest_at(tmp_path, "").write_bytes(b"")

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False,
        "Output of the last run was not reused (the manifest.json of the last run could not be read: "
        "manifest.json, JSONDecodeError: Expecting value: line 1 column 1 (char 0))",
    )


def test_decision_with_an_unreadable_manifest_comes_before_the_other_reasons(tmp_path):
    """Also when the extractor reports no output: the manifest is what failed."""
    _manifest_at(tmp_path, "").write_bytes(b"")

    decision = output_reuse_decision(_Extractor(False), tmp_path)

    assert "could not be read" in decision.reason
    assert decision.level == "warning"


@pytest.mark.parametrize("folder", LAYOUTS.values(), ids=LAYOUTS.keys())
@pytest.mark.parametrize("content", NOT_AN_OBJECT)
def test_decision_with_a_manifest_that_is_not_a_json_object(tmp_path, content, folder):
    _manifest_at(tmp_path, folder).write_text(content)

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False,
        not_reused(
            f"the manifest.json of the last run is not a JSON object: "
            f"{_named(folder)} holds {NOT_AN_OBJECT[content]}"
        ),
    )


@pytest.mark.skipif(os.name != "posix" or os.geteuid() == 0, reason="needs a file the user cannot read")
def test_decision_with_a_manifest_whose_file_cannot_be_read(tmp_path):
    path = _manifest_at(tmp_path, "20261201T090000_ab")
    path.write_text(json.dumps({"status": "ok"}))
    path.chmod(0)
    try:
        decision = output_reuse_decision(_Extractor(True), tmp_path)
    finally:
        path.chmod(0o600)

    assert decision.reuse is False
    assert decision.reason.startswith(not_reused(
        "the manifest.json of the last run could not be read: "
        "20261201T090000_ab/manifest.json, PermissionError: [Errno 13] Permission denied"
    )[:-1])


def test_decision_names_a_run_folder_with_a_line_break_on_one_line(tmp_path):
    _manifest_at(tmp_path, "20261201T090000_ab\nfake").write_text("[]")

    assert output_reuse_decision(_Extractor(True), tmp_path).reason == not_reused(
        "the manifest.json of the last run is not a JSON object: "
        "20261201T090000_ab fake/manifest.json holds a JSON array"
    )


@pytest.mark.parametrize("folder", LAYOUTS.values(), ids=LAYOUTS.keys())
def test_decision_reuses_a_readable_manifest_without_a_status(tmp_path, folder):
    """Only a manifest that cannot be read or is not an object is a reason (#214)."""
    _manifest_at(tmp_path, folder).write_text(json.dumps({"run_id": "r", "files": []}))

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(True)


def _count_manifest_reads(monkeypatch) -> list:
    """Each read of a file named manifest.json through Path.read_text (the real read)."""
    reads: list = []
    real_read_text = Path.read_text

    def read_text(self, *args, **kwargs):
        if self.name == "manifest.json":
            reads.append(self)
        return real_read_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", read_text)
    return reads


@pytest.mark.parametrize("status", ["ok", None])
@pytest.mark.parametrize("folder", LAYOUTS.values(), ids=LAYOUTS.keys())
def test_decision_reads_a_sound_manifest_once(tmp_path, monkeypatch, folder, status):
    """As at HEAD before #214: the manifest is read and parsed once per decision."""
    path = write_manifest(tmp_path / folder if folder else tmp_path, status, run_id="r", files=[])
    reads = _count_manifest_reads(monkeypatch)

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(True)
    assert reads == [path]


@pytest.mark.parametrize("status", ["error", "cancelled"])
@pytest.mark.parametrize("folder", LAYOUTS.values(), ids=LAYOUTS.keys())
def test_decision_reads_once_and_names_an_error_or_cancelled_run_as_before(
    tmp_path, monkeypatch, folder, status
):
    """The status line of #96/#191, with run id and number of files, read once."""
    path = write_manifest(
        tmp_path / folder if folder else tmp_path, status,
        run_id="20261201T090000_ab", files=[{"a": 1}, {"b": 2}],
    )
    reads = _count_manifest_reads(monkeypatch)

    assert output_reuse_decision(_Extractor(True), tmp_path) == ReuseDecision(
        False, not_reused(f"status: {status}, run_id: 20261201T090000_ab, 2 files")
    )
    assert reads == [path]
    # The public function gives the same line for its other callers
    assert not_reused_message(tmp_path) == not_reused(
        f"status: {status}, run_id: 20261201T090000_ab, 2 files"
    )


@pytest.mark.parametrize("content", [b"", b"{not json", b"[1, 2]", b"null"])
def test_has_reusable_output_keeps_its_rule_for_a_manifest_that_cannot_be_read(tmp_path, content):
    """Run Extraction and the unattended run keep their rule (#214): no status."""
    _manifest_at(tmp_path, "20261201T090000_ab").write_bytes(content)

    assert last_run_status(tmp_path) is None
    assert unusable_run_status(tmp_path) is None
    assert has_reusable_output(_Extractor(True), tmp_path) is True


def test_decision_passes_exceptions_on(tmp_path):
    class Broken:
        def has_existing_output(self, output_dir):  # noqa: ARG002
            raise OSError("permission denied")

    write_manifest(tmp_path, "ok")
    with pytest.raises(OSError):
        output_reuse_decision(Broken(), tmp_path)


def test_check_failed_message():
    assert check_failed_message(OSError("permission\n  denied")) == not_reused(
        "the check of the output failed: OSError: permission denied"
    )
    assert check_failed_message(RuntimeError()) == not_reused(
        "the check of the output failed: RuntimeError"
    )


def test_last_run_notes(tmp_path):
    write_manifest(tmp_path, "error", notes=["File list discovery failed:\n database is locked", 3, "  "])

    assert last_run_notes(tmp_path) == ["File list discovery failed: database is locked"]


@pytest.mark.parametrize("notes", [None, "not a list", []])
def test_last_run_notes_without_notes(tmp_path, notes):
    write_manifest(tmp_path, "error", **({} if notes is None else {"notes": notes}))

    assert last_run_notes(tmp_path) == []


def test_unusable_output_message_names_the_reason():
    message = unusable_output_message("Chromium Session Restore", "error", ["database is locked", "second"])

    assert message == (
        "The last extraction of Chromium Session Restore ended with status 'error'. "
        "Run the extraction again.\n\nReason: database is locked; second"
    )


def test_unusable_output_message_shortens_long_notes():
    message = unusable_output_message("X", "error", ["a" * 2000])

    reason = message.split("Reason: ", 1)[1]
    assert len(reason) == 500
    assert reason.endswith("...")


def test_not_reused_message_names_the_run(tmp_path):
    write_manifest(tmp_path, "cancelled", run_id="20261201_090000_ab12cd34", files=[{}, {}, {}])

    assert not_reused_message(tmp_path) == (
        "Output of the last run was not reused "
        "(status: cancelled, run_id: 20261201_090000_ab12cd34, 3 files)"
    )


def test_not_reused_message_without_run_id_or_files(tmp_path):
    write_manifest(tmp_path, "error")

    assert not_reused_message(tmp_path) == "Output of the last run was not reused (status: error)"


@pytest.mark.parametrize("status", ["ok", "partial", None, ["error"], {"status": "error"}])
def test_not_reused_message_for_reusable_output(tmp_path, status):
    write_manifest(tmp_path, status, run_id="r1", files=[])

    assert not_reused_message(tmp_path) is None
    assert not_reused_message(tmp_path / "missing") is None


def test_unusable_output_message():
    assert unusable_output_message("IE DOM Storage", "error") == (
        "The last extraction of IE DOM Storage ended with status 'error'. "
        "Run the extraction again."
    )


# ---------------------------------------------------------------------------
# Every registered extractor
# ---------------------------------------------------------------------------

# Extractors whose existing output is not found from a manifest: File List
# never reuses its output, bulk_extractor and SwiftBeaver look for their own
# files. The rule still applies when they write an error manifest.
NO_MANIFEST_OUTPUT = {"file_list", "bulk_extractor", "swiftbeaver"}


def _with_manifest(output_dir: Path, status: str) -> None:
    """Both layouts: a manifest in the folder and one in a run folder."""
    write_manifest(output_dir, status)
    write_manifest(output_dir / "20261201T090000_abcd1234", status)


EXTRACTORS = sorted(e.metadata.name for e in _build_extractor_registry().get_all())


@pytest.mark.parametrize("name", EXTRACTORS)
def test_every_extractor_follows_the_rule(name, extractor_registry, tmp_path):
    extractor = extractor_registry.get(name)

    ok_dir = tmp_path / "ok"
    _with_manifest(ok_dir, "ok")
    existing = extractor.has_existing_output(ok_dir)
    assert has_reusable_output(extractor, ok_dir) is existing
    if name not in NO_MANIFEST_OUTPUT:
        assert existing is True, f"{name} does not find the output of an ok run"

    for status in ("error", "cancelled"):
        output_dir = tmp_path / status
        _with_manifest(output_dir, status)
        assert has_reusable_output(extractor, output_dir) is False, f"{name} reuses a {status} run"


def test_known_exceptions_exist(extractor_registry_names):
    assert NO_MANIFEST_OUTPUT <= set(extractor_registry_names)


# ---------------------------------------------------------------------------
# A run cancelled while it ran (issue #177)
# ---------------------------------------------------------------------------

NOTE = "The run was cancelled while this extraction ran"


def test_mark_run_cancelled_keeps_the_manifest_and_names_the_status_it_had(tmp_path):
    path = write_manifest(tmp_path, "ok", run_id="r1", files=[{"name": "a"}], notes=["first"])

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r2")

    assert mark == CancelledMark(path, "rewritten", written_status="ok")
    manifest = json.loads(path.read_text())
    assert manifest == {
        "run_id": "r1",
        "files": [{"name": "a"}],
        "notes": ["first", f"{NOTE} (status written by the extractor: 'ok')"],
        "status": "cancelled",
        "status_written_by_extractor": "ok",
    }
    assert unusable_run_status(tmp_path) == "cancelled"
    assert not list(tmp_path.glob("*.tmp"))


def test_mark_run_cancelled_leaves_the_manifest_of_another_run(tmp_path):
    """expected_run_id (#190): the manifest of an earlier run is its record."""
    path = write_manifest(tmp_path, "ok", run_id="r1", files=[])
    before = path.read_text()

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r2", expected_run_id="r2")

    assert mark == CancelledMark(path, "other_run", written_status="ok")
    assert path.read_text() == before


@pytest.mark.parametrize("manifest_run_id", ["r2", None])
def test_mark_run_cancelled_marks_the_manifest_of_this_run_or_one_without_run_id(tmp_path, manifest_run_id):
    path = write_manifest(tmp_path, "ok", run_id=manifest_run_id, files=[])

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r2", expected_run_id="r2")

    assert mark.action == "rewritten"
    assert json.loads(path.read_text())["status"] == "cancelled"


def test_mark_run_cancelled_names_a_missing_status(tmp_path):
    path = write_manifest(tmp_path, files=[])

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert mark == CancelledMark(path, "rewritten", written_status=None)
    manifest = json.loads(path.read_text())
    assert manifest["status_written_by_extractor"] is None
    assert manifest["notes"] == [f"{NOTE} (status written by the extractor: None)"]


def test_mark_run_cancelled_leaves_a_cancelled_manifest_as_it_is(tmp_path):
    path = write_manifest(tmp_path, "cancelled", notes=["Extraction cancelled by user"])
    before = path.read_text()

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert mark == CancelledMark(path, "already_cancelled", written_status="cancelled")
    assert path.read_text() == before


def test_mark_run_cancelled_adds_the_error_also_to_a_cancelled_manifest(tmp_path):
    path = write_manifest(tmp_path, "cancelled", notes=["Extraction cancelled by user"])

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r", error="source closed")

    assert mark.action == "already_cancelled"
    assert json.loads(path.read_text()) == {
        "status": "cancelled",
        "notes": [
            "Extraction cancelled by user",
            "The extractor ended with an error after the cancel: source closed",
        ],
    }


def test_mark_run_cancelled_writes_a_manifest_where_there_is_none(tmp_path):
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    (output_dir / "part.bin").write_bytes(b"x")

    mark = mark_run_cancelled(output_dir, NOTE, extractor_name="x", run_id="r")

    assert mark == CancelledMark(output_dir / "manifest.json", "written")
    assert json.loads(mark.path.read_text()) == {
        "extractor": "x", "run_id": "r", "status": "cancelled", "notes": [NOTE],
    }


def test_mark_run_cancelled_writes_beside_a_run_folder_with_only_a_partial_manifest(tmp_path):
    """Chromium and Firefox Cache write manifest.partial.json during the run: it is no manifest.json."""
    run_dir = tmp_path / "20261201T090000_ab"
    run_dir.mkdir()
    partial = run_dir / "manifest.partial.json"
    partial.write_text(json.dumps({"run_id": "20261201T090000_ab", "files": []}))
    before = partial.read_bytes()

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert mark == CancelledMark(tmp_path / "manifest.json", "written")
    assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "cancelled"
    assert partial.read_bytes() == before
    assert sorted(path.name for path in run_dir.iterdir()) == ["manifest.partial.json"]


@pytest.mark.parametrize("content", [b'{"status": "ok", "fil', b"\xff\xfe not utf-8", b"[1, 2]"])
def test_mark_run_cancelled_keeps_the_bytes_of_an_unreadable_manifest(tmp_path, content):
    (tmp_path / "manifest.json").write_bytes(content)

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    kept = tmp_path / "manifest.json.unreadable"
    assert mark == CancelledMark(tmp_path / "manifest.json", "replaced_unreadable", unreadable_copy=kept)
    assert kept.read_bytes() == content
    assert json.loads((tmp_path / "manifest.json").read_text()) == {
        "extractor": "x", "run_id": "r", "status": "cancelled",
        "notes": [
            NOTE,
            "The manifest written by the extractor could not be read; "
            "it was kept as manifest.json.unreadable",
        ],
    }
    assert last_run_status(tmp_path) == "cancelled"
    # The kept copy is not taken for the manifest of the run
    assert last_run_manifest(tmp_path) == tmp_path / "manifest.json"
    assert not list(tmp_path.glob("*.tmp"))


def test_mark_run_cancelled_overwrites_no_kept_copy(tmp_path):
    (tmp_path / "manifest.json").write_bytes(b"{broken")
    (tmp_path / "manifest.json.unreadable").write_bytes(b"there before")

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert mark.unreadable_copy == tmp_path / "manifest.json.unreadable.1"
    assert (tmp_path / "manifest.json.unreadable").read_bytes() == b"there before"
    assert (tmp_path / "manifest.json.unreadable.1").read_bytes() == b"{broken"
    assert "it was kept as manifest.json.unreadable.1" in json.loads(
        (tmp_path / "manifest.json").read_text()
    )["notes"][1]


def test_mark_run_cancelled_keeps_the_unreadable_manifest_in_its_run_folder(tmp_path):
    """Extractors with one folder per run: the new manifest is written at the path of the unreadable one."""
    run_dir = tmp_path / "20261201T090000_ab"
    run_dir.mkdir()
    (run_dir / "manifest.json").write_bytes(b"{broken")

    mark = mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert mark.path == run_dir / "manifest.json"
    assert mark.unreadable_copy == run_dir / "manifest.json.unreadable"
    assert not (tmp_path / "manifest.json").exists()
    assert last_run_status(tmp_path) == "cancelled"


def test_mark_run_cancelled_that_cannot_write_leaves_the_unreadable_manifest(tmp_path, monkeypatch):
    (tmp_path / "manifest.json").write_bytes(b"{broken")

    def fail(self, *args, **kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "write_text", fail)
    with pytest.raises(OSError):
        mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r")

    assert (tmp_path / "manifest.json").read_bytes() == b"{broken"
    assert sorted(path.name for path in tmp_path.iterdir()) == ["manifest.json"]


def test_mark_run_cancelled_marks_the_manifest_of_the_last_run_folder(tmp_path):
    """Extractors with one folder per run: the manifest of the run, not a new one beside it."""
    path = write_manifest(tmp_path / "20261201T090000_ab", "ok")

    assert mark_run_cancelled(tmp_path, NOTE, extractor_name="x", run_id="r").path == path

    assert json.loads(path.read_text())["status"] == "cancelled"
    assert not (tmp_path / "manifest.json").exists()
