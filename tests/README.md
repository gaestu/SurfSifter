# Test Suite Guide

## Running Tests

### Default (non-GUI, non-slow, non-compat)
```bash
poetry run pytest -n auto -m "not gui_offscreen and not gui_live and not slow and not compat" -q
```

### GUI Tests (offscreen)
```bash
QT_QPA_PLATFORM=offscreen poetry run pytest -n auto -m gui_offscreen --override-ini addopts= -q
```

### One File or One Test
```bash
poetry run pytest tests/path/to/test.py -v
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

## Parallel Runs and Temporary Files

`-n auto` (pytest-xdist) starts one worker process per processor core and
hands the tests out to them. On 16 cores the default suite takes about
2 minutes and the GUI suite under 1 minute; without `-n` they take about
20 and 5 minutes. The CI jobs run without `-n`.

- **While working on a change**, run the test files it touches. **Before a
  commit**, run the default suite and the GUI suite.
- Leave `-n` out for one file, for `--pdb` and for `-s`: starting the workers
  costs a few seconds, and a worker has no terminal.
- A test must not depend on another test or on the order of the tests: each
  worker runs its own part, in an order of its own. A test writes only below
  `tmp_path` (or another temporary folder), never into the source tree.
- **Temporary files are in memory.** Where `/dev/shm` exists and has 2 GB
  free, the root `conftest.py` sets `TMPDIR` to
  `/dev/shm/surfsifter-tests-<user id>`, so `tmp_path` and the `tempfile`
  module write there. Most tests create SQLite databases, and SQLite waits for
  the disk after every transaction; in memory a run is about twice as fast.
  A run on the disk: `TMPDIR=/tmp poetry run pytest ...` (a `TMPDIR` that is
  set is left alone).
- **The folder of a passed test is removed at once**, that of a failed test
  is kept for the last three runs (`tmp_path_retention_policy = failed` in
  `pytest.ini`). A run of all tests wrote about 11 GB otherwise; now it holds
  about 150 MB at a time.
- A file name read from a disk can hold a lone surrogate (`"name\udcff.jpg"`).
  A worker cannot send such a text to the main process;
  `tests/fixtures/parallel_report_text.py` writes it as an escape in the test
  report. Without it the run stopped early with an `INTERNALERROR` and a
  summary line that counted only the tests run until then.
- A test process waits at its end for Qt threads of the application that
  still run (`tests/fixtures/qt_threads_at_exit.py`) and names them
  ("Waited for threads still running ..."). Qt ends a process in which a
  thread object is destroyed while its thread runs; without the wait a run
  could end with exit status 134 after all its tests had passed.
- When a worker ends (`worker 'gw3' crashed while running ...`), the process
  was ended from native code, for example by Qt (`QThread: Destroyed while
  thread is still running`). The message is in the output of the worker: run
  again with `--capture=no` to see it.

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
- `e01`: needs an E01 image, and the PyEWF/PyTSK3 libraries have threading faults. The tests that carry the marker make their image themselves with `ewfacquirestream` (and, for a file system, `mkntfs` and `ntfscp`, or `mke2fs`, `mformat` and `mcopy` for a whole folder tree on ext4 and FAT) and are skipped where a program is missing.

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
