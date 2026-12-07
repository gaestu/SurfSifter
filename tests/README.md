# Test Suite Guide

## Running Tests

### Default (non-GUI, non-slow, non-compat)
```bash
poetry run pytest -m "not gui_offscreen and not gui_live and not slow and not compat"
```

### CI / Fast
```bash
poetry run pytest -m "not gui_offscreen and not gui_live and not slow and not compat" --tb=short -q
```

### GUI Tests (offscreen)
```bash
QT_QPA_PLATFORM=offscreen poetry run pytest -m gui_offscreen --override-ini addopts= -q
```

### GUI Tests (live display)
```bash
poetry run pytest -m gui_live --override-ini addopts= -q
```

### Slow Tests
```bash
poetry run pytest -m "slow and not gui_offscreen" --override-ini addopts= -q
```

### Integration Tests
```bash
poetry run pytest -m integration
```

### End-to-End Tests
```bash
poetry run pytest -m e2e
```

### Compatibility Tests
```bash
poetry run pytest -m compat --override-ini addopts= -q
```

A marker selects its tests in the whole tree: a GUI test or a compat test can
live outside `tests/gui` or `tests/compat`, so do not narrow these commands to
a folder.

## Test Selection in CI

Every test runs in at least one job of `.github/workflows/test.yml`, or carries
a marker of the "Run by hand" list below. The jobs select by marker:

| Marker | Job | Command |
|--------|-----|---------|
| none of the markers below (`unit`, `integration`, `e2e`, `pyewf` included) | `test` (Python 3.12 and 3.13) | `pytest -m "not gui_offscreen and not gui_live and not slow and not compat and not e01"` |
| `compat` | `compat` | `pytest -m compat` |
| `slow` | `slow` (a `slow` GUI test: `gui`; a `slow` compat test also: `compat`) | `pytest -m "slow and not gui_offscreen"` |
| `gui_offscreen` | `gui` | `pytest -m gui_offscreen` (Qt on the offscreen platform) |
| `gui_live` | none: run by hand | |
| `e01` | none: run by hand | |

`scripts/check_test_selection.py` (a step of the `compat` job) collects the
tests of each pytest command of the workflow, without running them, and fails
when a test is in none of them and carries no marker of the list below, or when
a test file cannot be collected. Run it before you add a marker or change a job:

```bash
poetry run python scripts/check_test_selection.py
```

### Run by hand

The check reads this list; each item is ``- `marker`: reason``.

- `gui_live`: needs a live display; a CI runner has none. No test carries the marker today.
- `e01`: needs an E01 image, and the PyEWF/PyTSK3 libraries have threading faults. No test carries the marker today.

The benchmarks (`slow`; `tests/app/test_*_benchmark.py`,
`tests/gui/app/test_*_benchmark.py`) are selected by the `slow` and `gui` jobs
but skip there: each runs only when its environment variable gives a row count
(for example `URL_QUERY_BENCH_ROWS`; the module docstring names it). They are
run by hand when a query or the loading of a case is changed.

## Test Organization (mirrors src/)

- `tests/app/` — app-level logic and models
- `tests/core/` — core utilities, DB, validation, registry
- `tests/extractors/` — extractor logic and shared extractor helpers
- `tests/reports/` — report generation and modules
- `tests/gui/` — Qt/PySide GUI tests (with GUI-specific fixtures)
- `tests/integration/` — cross-module integration tests
- `tests/compat/` — legacy/backward-compatibility checks
- `tests/fixtures/` — shared fixtures/helpers

## Markers

- `gui_offscreen` / `gui_live` — GUI tests
- `integration` — cross-module or system-level tests
- `e2e` — full pipeline tests
- `slow` — long-running tests
- `compat` — backward compatibility checks
- `e01`, `pyewf` — tests requiring E01 / pyewf

Which job runs which marker: "Test Selection in CI" above. A new marker needs a
job, or a line in the "Run by hand" list.

## Notes

- Most GUI tests are under `tests/gui/` and use its conftest; some live elsewhere (for example
  `tests/reports/`), so GUI tests are selected by the `gui_offscreen` marker, not by folder.
- Default runs exclude GUI + slow + compat to keep the baseline fast and stable.
- A test that opens a blocking dialog it did not patch fails instead of hanging
  (`tests/fixtures/qt_modal_guard.py`). This applies to every test once PySide6
  is loaded, and covers the static `QMessageBox`, `QFileDialog`, `QInputDialog`,
  `QColorDialog` and `QFontDialog` functions and `QDialog.exec()`. The test also
  fails at teardown when the code under test caught the guard's exception. A test that
  expects a dialog patches it itself, for example
  `monkeypatch.setattr(QMessageBox, "question", staticmethod(lambda *a, **k: QMessageBox.Yes))`.
  `QMenu.exec()` is not covered.
