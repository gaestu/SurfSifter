"""Chromium Extensions: the state from Secure Preferences and Preferences (#160).

Chrome and Edge on Windows and macOS keep ``extensions.settings`` in
``Secure Preferences``; on the real profiles checked for #160 (Chrome 68 to
Edge 141) ``Preferences`` never held it. The entries below follow the
structure of those files, with invented IDs and values.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from core.database.schema.definitions import _extensions_pre_insert
from extractors._shared.timestamps import webkit_to_iso
from extractors.browser.chromium.extensions import ChromiumExtensionsExtractor
from extractors.browser.chromium._embedded_discovery import _root_suffix_patterns
from extractors.browser.chromium._patterns import get_artifact_patterns
from extractors.browser.chromium.extensions._preferences import (
    disable_reasons_bitmask,
    read_extension_state,
    state_file_patterns,
)
from extractors.browser.chromium.extensions._schemas import decode_disable_reasons
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

EXT_ID = "abcdefghijklmnopabcdefghijklmnop"
VERSION = "1.0_0"
PROFILE = "Users/A/AppData/Local/Google/Chrome/User Data/Default"
SECURE = f"{PROFILE}/Secure Preferences"
PREFS = f"{PROFILE}/Preferences"

FIRST_INSTALL = "13300000000000000"
LAST_UPDATE = "13310000000000000"
OLD_INSTALL = "13290000000000000"


def _entry(**fields):
    """An entry of extensions.settings as current versions write it."""
    entry = {
        "active_permissions": {"api": ["storage"], "explicit_host": [], "manifest_permissions": []},
        "creation_flags": 9,
        "first_install_time": FIRST_INSTALL,
        "from_webstore": True,
        "last_update_time": LAST_UPDATE,
        "location": 1,
        "path": f"{EXT_ID}\\{VERSION}",
        "was_installed_by_default": False,
        "was_installed_by_oem": False,
    }
    entry.update(fields)
    return {key: value for key, value in entry.items() if value is not None}


def _secure_file(entries):
    return {
        "extensions": {"settings": entries},
        "protection": {"macs": {"extensions": {"settings": {k: "0" * 64 for k in entries}}}},
    }


def _prefs_file(entries=None):
    """Preferences as Chrome on Windows writes it: no extensions.settings."""
    extensions = {"last_chrome_version": "141.0.0.0", "alerts": {"initialized": True}}
    if entries is not None:
        extensions["settings"] = entries
    return {"extensions": extensions, "profile": {"name": "Person 1"}}


@pytest.fixture
def roots(tmp_path, monkeypatch):
    roots = make_partition_roots(tmp_path, count=1)
    patch_open_ewf_partition(monkeypatch, roots)
    return roots


def _write(conn, evidence_id, root, rel_path, content: bytes):
    write_file(root, rel_path, content)
    add_to_file_list(conn, evidence_id, f"/{rel_path}", 1)


def _write_extension(conn, evidence_id, root):
    ext_dir = f"{PROFILE}/Extensions/{EXT_ID}/{VERSION}"
    manifest = {"name": "Extension", "version": "1.0", "manifest_version": 3}
    _write(conn, evidence_id, root, f"{ext_dir}/manifest.json", json.dumps(manifest).encode())


def _setup(evidence_db, case_context, root, *, secure=None, prefs=None):
    """Write the extension and the state files given (a dict or raw bytes)."""
    _write_extension(evidence_db, case_context.evidence_id, root)
    for rel_path, content in ((SECURE, secure), (PREFS, prefs)):
        if content is None:
            continue
        data = content if isinstance(content, bytes) else json.dumps(content).encode()
        _write(evidence_db, case_context.evidence_id, root, rel_path, data)


def _config(evidence_db, case_context):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


def _extract(tmp_path, roots, evidence_db, case_context, callbacks=None, fs_class=PartitionFS):
    output_dir = tmp_path / "output"
    callbacks = callbacks or mock_callbacks()
    with pytest.MonkeyPatch.context() as mp:
        search_only(mp, "chromium_extensions", ("chrome",))
        ChromiumExtensionsExtractor().run_extraction(
            fs_class(roots[1], 1, EWF_PATHS), output_dir,
            _config(evidence_db, case_context), callbacks,
        )
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return output_dir, manifest


def _ingest(output_dir, evidence_db, case_context):
    ChromiumExtensionsExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        _config(evidence_db, case_context), mock_callbacks(),
    )
    rows = evidence_db.execute(
        "SELECT enabled, disable_reasons, install_time, update_time, state_source_path"
        " FROM browser_extensions WHERE evidence_id = ?",
        (case_context.evidence_id,),
    ).fetchall()
    return [tuple(row) for row in rows]


def _only_extension(manifest):
    [ext] = manifest["extensions"]
    return ext


class TestWhereTheStateIs:

    def test_only_in_secure_preferences(self, tmp_path, roots, evidence_db, case_context):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(state=0, disable_reasons=1)}),
            prefs=_prefs_file(),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        ext = _only_extension(manifest)
        assert ext["enabled"] == 0
        assert ext["state_source_path"].lstrip("/") == SECURE
        assert ext["state_source_kind"] == "secure_preferences"
        assert manifest["status"] == "ok"
        assert _ingest(output_dir, evidence_db, case_context) == [
            (0, 1, webkit_to_iso(int(FIRST_INSTALL)), webkit_to_iso(int(LAST_UPDATE)), f"/{SECURE}"),
        ]

    def test_only_in_preferences(self, tmp_path, roots, evidence_db, case_context):
        # As Chromium on Linux keeps it; an older entry with install_time
        _setup(
            evidence_db, case_context, roots[1],
            prefs=_prefs_file({EXT_ID: {"state": 1, "install_time": OLD_INSTALL, "location": 1}}),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        ext = _only_extension(manifest)
        assert ext["enabled"] == 1
        assert ext["state_source_path"].lstrip("/") == PREFS
        assert _ingest(output_dir, evidence_db, case_context) == [
            (1, None, webkit_to_iso(int(OLD_INSTALL)), None, f"/{PREFS}"),
        ]

    def test_in_both_the_entry_of_secure_preferences_is_taken_whole(
        self, tmp_path, roots, evidence_db, case_context,
    ):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(disable_reasons=[8192])}),
            prefs=_prefs_file({EXT_ID: {"state": 1, "install_time": OLD_INSTALL, "location": 4}}),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        ext = _only_extension(manifest)
        assert ext["enabled"] == 0
        assert ext["disable_reasons"] == 8192
        # No field of the entry of Preferences
        assert ext["install_location"] == 1
        assert ext["install_time_utc"] == webkit_to_iso(int(FIRST_INSTALL))
        assert ext["state_source_path"].lstrip("/") == SECURE

        # The difference in the state is a warning that names both files
        [warning] = [
            w for w in manifest["extraction_warnings"]
            if w["item_name"] == "extensions.settings.state"
        ]
        assert warning["source_file"].lstrip("/") == SECURE
        context = warning["context_json"]
        if isinstance(context, str):
            context = json.loads(context)
        assert context["used"].lstrip("/") == SECURE
        assert context["not_used"].lstrip("/") == PREFS
        assert _ingest(output_dir, evidence_db, case_context)[0][4] == f"/{SECURE}"

    def test_in_both_with_the_same_state_no_warning(self, tmp_path, roots, evidence_db, case_context):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(state=1)}),
            prefs=_prefs_file({EXT_ID: {"state": 1, "location": 1}}),
        )

        _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert _only_extension(manifest)["state_source_path"].lstrip("/") == SECURE
        assert not [
            w for w in manifest.get("extraction_warnings", [])
            if w["item_name"] == "extensions.settings.state"
        ]

    def test_in_neither_the_state_is_unknown(self, tmp_path, roots, evidence_db, case_context):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({}),
            prefs=_prefs_file(),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        ext = _only_extension(manifest)
        assert ext["enabled"] is None
        assert "state_source_path" not in ext
        assert manifest["status"] == "ok"
        assert _ingest(output_dir, evidence_db, case_context) == [(None, None, None, None, None)]

    def test_without_state_files_the_state_is_unknown(self, tmp_path, roots, evidence_db, case_context):
        _setup(evidence_db, case_context, roots[1])

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert _only_extension(manifest)["enabled"] is None
        assert _ingest(output_dir, evidence_db, case_context) == [(None, None, None, None, None)]


def test_both_files_are_copied_and_recorded_with_size_and_hash(tmp_path, roots, evidence_db, case_context):
    secure = json.dumps(_secure_file({EXT_ID: _entry(state=1)})).encode()
    prefs = json.dumps(_prefs_file()).encode()
    _setup(evidence_db, case_context, roots[1], secure=secure, prefs=prefs)

    output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    by_type = {
        f["type"]: f for f in manifest["files"] if f.get("artifact_type") == "chromium_preferences"
    }
    assert set(by_type) == {"secure_preferences", "preferences"}
    for kind, content, rel_path in (("secure_preferences", secure, SECURE), ("preferences", prefs, PREFS)):
        entry = by_type[kind]
        assert entry["source_path"].lstrip("/") == rel_path
        assert entry["size_bytes"] == len(content)
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
        assert (output_dir / entry["path"]).read_bytes() == content
    assert by_type["secure_preferences"]["path"].endswith("_Secure_Preferences.json")


class TestAStateFileThatCannotBeUsed:

    def test_not_json_ends_the_run_partial_with_the_file_named(
        self, tmp_path, roots, evidence_db, case_context,
    ):
        broken = b'{"extensions": {"settings": {'
        _setup(evidence_db, case_context, roots[1], secure=broken, prefs=_prefs_file())

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert manifest["status"] == "partial"
        assert any("Secure Preferences" in n and SECURE in n for n in manifest["notes"])
        assert _only_extension(manifest)["enabled"] is None
        # The copy is kept, with its hash, as read
        [entry] = [f for f in manifest["files"] if f.get("type") == "secure_preferences"]
        assert entry["sha256"] == hashlib.sha256(broken).hexdigest()
        assert entry["parse_error"]
        assert (output_dir / entry["path"]).read_bytes() == broken

    def test_settings_not_an_object_ends_the_run_partial(self, tmp_path, roots, evidence_db, case_context):
        _setup(
            evidence_db, case_context, roots[1],
            prefs=json.dumps({"extensions": {"settings": ["x"]}}).encode(),
        )

        _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert manifest["status"] == "partial"
        assert any(PREFS in n for n in manifest["notes"])

    def test_unreadable_ends_the_run_partial_with_the_file_named(
        self, tmp_path, evidence_db, case_context, monkeypatch,
    ):
        class UnreadableSecurePreferences(PartitionFS):
            def read_file(self, path, *args, **kwargs):
                if path.endswith("Secure Preferences"):
                    raise OSError("read error at sector 42")
                return super().read_file(path, *args, **kwargs)

            # The listed read goes through open_for_stream (#227)
            def open_for_stream(self, path, *args, **kwargs):
                if path.endswith("Secure Preferences"):
                    raise OSError("read error at sector 42")
                return super().open_for_stream(path, *args, **kwargs)

        roots = make_partition_roots(tmp_path, count=1)
        patch_open_ewf_partition(monkeypatch, roots, fs_class=UnreadableSecurePreferences)
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(state=1)}),
            prefs=_prefs_file(),
        )
        callbacks = mock_callbacks()

        _, manifest = _extract(
            tmp_path, roots, evidence_db, case_context, callbacks,
            fs_class=UnreadableSecurePreferences,
        )

        assert manifest["status"] == "partial"
        assert any(SECURE in n and "read error at sector 42" in n for n in manifest["notes"])
        [entry] = [f for f in manifest["files"] if f.get("type") == "secure_preferences"]
        assert entry["copy_status"] == "error"
        warnings = [c.args[0] for c in callbacks.on_log.call_args_list if c.args[1:] == ("warning",)]
        assert any("Secure Preferences" in w for w in warnings)


class TestReadExtensionState:

    @pytest.mark.parametrize(
        ("settings", "expected"),
        [
            ({"state": 1}, (1, 0)),
            ({"state": 0, "disable_reasons": 1}, (0, 1)),
            ({"state": 2}, (0, 0)),
            # The state field decides where both are there (older versions)
            ({"state": 1, "disable_reasons": 8192}, (1, 8192)),
            # Newer versions: a list of the bit values
            ({"disable_reasons": []}, (1, 0)),
            ({"disable_reasons": [8192]}, (0, 8192)),
            ({"disable_reasons": [1, 134217728]}, (0, 134217729)),
            ({"disable_reasons": 0}, (1, 0)),
            ({"disable_reasons": 8192}, (0, 8192)),
            # Current Chromium removes both for an enabled extension
            ({"location": 1}, (1, 0)),
            # A form that is not known: unknown
            ({"state": "1"}, (None, 0)),
            ({"disable_reasons": "x"}, (None, 0)),
            # A list item that is not an int is left out, as Chromium does
            ({"disable_reasons": ["x"]}, (1, 0)),
        ],
    )
    def test_state(self, settings, expected):
        assert read_extension_state(settings) == expected

    def test_bitmask_of_a_value_that_is_neither_int_nor_list(self):
        assert disable_reasons_bitmask({"a": 1}) == (None, False)
        assert disable_reasons_bitmask(True) == (None, False)


def test_disable_reason_names_follow_chromium():
    # disable_reason.h: 1 << 13 and 1 << 27
    assert decode_disable_reasons(8192) == "external_extension"
    assert decode_disable_reasons(1 << 27) == "by_another_extension"
    assert decode_disable_reasons(1 | 256) == "user_action, not_verified"
    assert decode_disable_reasons(1 << 30) == "unknown_bits(1073741824)"


def test_state_file_patterns_find_both_files_of_a_profile():
    patterns = dict(state_file_patterns("chrome"))
    assert patterns[f"{SECURE}".replace("Users/A/", "Users/*/")] == "secure_preferences"
    assert patterns[f"{PREFS}".replace("Users/A/", "Users/*/")] == "preferences"
    assert set(get_artifact_patterns("chrome", "extension_state")) == set(patterns)


def test_state_file_patterns_of_an_embedded_root():
    root = "/Users/A/AppData/Local/App/EBWebView"
    patterns = dict(state_file_patterns("chromium_embedded", [root]))
    assert patterns[f"{root}/Default/Secure Preferences"] == "secure_preferences"
    assert patterns[f"{root}/Secure Preferences"] == "secure_preferences"
    assert patterns[f"{root}/Default/Preferences"] == "preferences"


def test_file_list_search_of_embedded_roots_finds_secure_preferences():
    # The partitions to open are chosen with these patterns (#160 review)
    suffixes = _root_suffix_patterns("extension_state")
    assert "Default/Secure Preferences" in suffixes
    assert "Default/Preferences" in suffixes


def test_pre_insert_keeps_an_unknown_state():
    assert _extensions_pre_insert({"enabled": None})["enabled"] is None
    assert _extensions_pre_insert({"enabled": True})["enabled"] == 1
    assert _extensions_pre_insert({"enabled": 0})["enabled"] == 0


class TestStateFilesFromAnUntrustedEvidence:
    """A crafted state file ends the run partial and does not hide others."""

    OTHER_PROFILE = "Users/B/AppData/Local/Google/Chrome/User Data/Default"

    def _two_users(self, evidence_db, case_context, root, bad: bytes):
        _setup(evidence_db, case_context, root, secure=bad)
        other_ext = f"{self.OTHER_PROFILE}/Extensions/{EXT_ID}/{VERSION}/manifest.json"
        _write(evidence_db, case_context.evidence_id, root, other_ext,
               json.dumps({"name": "Other", "version": "1.0", "manifest_version": 3}).encode())
        _write(evidence_db, case_context.evidence_id, root, f"{self.OTHER_PROFILE}/Secure Preferences",
               json.dumps(_secure_file({EXT_ID: _entry(state=0, disable_reasons=1)})).encode())

    def test_bad_file_is_named_and_the_other_user_keeps_his_state(
        self, tmp_path, roots, evidence_db, case_context,
    ):
        # A number too long for Python to convert (a ValueError, not a JSONDecodeError)
        bad = b'{"extensions": {"settings": {"x": {"state": ' + b"1" * 5000 + b"}}}}"
        self._two_users(evidence_db, case_context, roots[1], bad)

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert manifest["status"] == "partial"
        assert any(SECURE in n for n in manifest["notes"])
        by_name = {e["name"]: e for e in manifest["extensions"]}
        assert by_name["Other"]["enabled"] == 0
        assert by_name["Extension"]["enabled"] is None
        # The copy of the bad file is listed with its hash
        [entry] = [
            f for f in manifest["files"]
            if f.get("type") == "secure_preferences" and f["source_path"].lstrip("/") == SECURE
        ]
        assert entry["sha256"] == hashlib.sha256(bad).hexdigest()
        assert entry["parse_error"]
        _ingest(output_dir, evidence_db, case_context)

    def test_location_that_is_no_number_is_a_warning(self, tmp_path, roots, evidence_db, case_context):
        self._two_users(
            evidence_db, case_context, roots[1],
            json.dumps(_secure_file({EXT_ID: _entry(state=1, location=[1])})).encode(),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert manifest["status"] == "ok"
        by_name = {e["name"]: e for e in manifest["extensions"]}
        assert by_name["Extension"]["enabled"] == 1
        assert by_name["Extension"]["install_location"] is None
        assert by_name["Other"]["enabled"] == 0
        assert any(
            w["item_name"] == "location" and w["item_value"] == "[1]"
            for w in manifest["extraction_warnings"]
        )
        _ingest(output_dir, evidence_db, case_context)

    def test_huge_location_does_not_stop_the_ingestion(self, tmp_path, roots, evidence_db, case_context):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(state=1, location=1 << 64)}),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert _only_extension(manifest)["install_location"] is None
        assert _ingest(output_dir, evidence_db, case_context)[0][0] == 1
        assert any(w["item_name"] == "location" for w in manifest["extraction_warnings"])

    def test_huge_disable_reasons_does_not_stop_the_ingestion(
        self, tmp_path, roots, evidence_db, case_context,
    ):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(disable_reasons=[1 << 64, 1])}),
        )

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert _only_extension(manifest)["enabled"] == 0
        assert _ingest(output_dir, evidence_db, case_context)[0][:2] == (0, 1)
        assert any(
            w["item_name"] == "disable_reasons" for w in manifest["extraction_warnings"]
        )

    def test_partly_written_copy_is_removed(
        self, tmp_path, roots, evidence_db, case_context, monkeypatch,
    ):
        _setup(
            evidence_db, case_context, roots[1],
            secure=_secure_file({EXT_ID: _entry(state=1)}), prefs=_prefs_file(),
        )
        original = Path.write_bytes

        def write_half(self, data):
            if self.name.endswith("_Secure_Preferences.json"):
                original(self, data[: len(data) // 2])
                raise OSError("disk full")
            return original(self, data)

        monkeypatch.setattr(Path, "write_bytes", write_half)

        output_dir, manifest = _extract(tmp_path, roots, evidence_db, case_context)

        assert manifest["status"] == "partial"
        [entry] = [f for f in manifest["files"] if f.get("type") == "secure_preferences"]
        assert entry["copy_status"] == "error"
        assert "path" not in entry
        assert not list(output_dir.glob("*_Secure_Preferences.json"))


def test_state_and_disable_reasons_that_disagree_give_a_warning(tmp_path, roots, evidence_db, case_context):
    _setup(
        evidence_db, case_context, roots[1],
        secure=_secure_file({EXT_ID: _entry(state=1, disable_reasons=[8192])}),
    )

    _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    # The state decides (older versions write both), and the difference is recorded
    assert _only_extension(manifest)["enabled"] == 1
    [warning] = [
        w for w in manifest["extraction_warnings"] if w["item_name"] == "extensions.settings.state"
    ]
    assert "state=1" in warning["item_value"]


def test_unexpected_error_in_the_entries_ends_the_run_partial(
    tmp_path, roots, evidence_db, case_context, monkeypatch,
):
    from extractors.browser.chromium.extensions import _preferences

    def broken(settings):
        raise TypeError("a form not handled")

    monkeypatch.setattr(_preferences, "read_extension_state", broken)
    content = json.dumps(_secure_file({EXT_ID: _entry(state=1)})).encode()
    _setup(evidence_db, case_context, roots[1], secure=content)

    _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    assert manifest["status"] == "partial"
    assert any(SECURE in n and "a form not handled" in n for n in manifest["notes"])
    assert _only_extension(manifest)["enabled"] is None
    [entry] = [f for f in manifest["files"] if f.get("type") == "secure_preferences"]
    assert entry["sha256"] == hashlib.sha256(content).hexdigest()


def test_unexpected_error_in_one_file_does_not_stop_the_next(
    tmp_path, roots, evidence_db, case_context, monkeypatch,
):
    from extractors.browser.chromium.extensions import _preferences

    original = _preferences._parse_single_preferences_file

    def broken_for_secure(evidence_fs, path_str, *args, **kwargs):
        if path_str.endswith("Secure Preferences"):
            raise RuntimeError("unexpected")
        return original(evidence_fs, path_str, *args, **kwargs)

    monkeypatch.setattr(_preferences, "_parse_single_preferences_file", broken_for_secure)
    _setup(
        evidence_db, case_context, roots[1],
        secure=_secure_file({EXT_ID: _entry(state=1)}),
        prefs=_prefs_file({EXT_ID: {"state": 0, "location": 1}}),
    )

    _, manifest = _extract(tmp_path, roots, evidence_db, case_context)

    assert manifest["status"] == "partial"
    assert any(SECURE in n and "unexpected" in n for n in manifest["notes"])
    # Preferences of the same profile is still read
    assert _only_extension(manifest)["enabled"] == 0
