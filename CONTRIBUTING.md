# Contributing

## Development Setup

1. Fork and clone the repository.
2. Install dependencies:
   ```bash
   poetry install
   ```
3. Run the app:
   ```bash
   poetry run surfsifter
   ```

## Running Tests

- Fast default suite:
  ```bash
  poetry run pytest -n auto -m "not gui_offscreen and not gui_live and not slow and not compat" -q
  ```
- Compatibility tests:
  ```bash
  poetry run pytest -m compat --override-ini addopts= -q
  ```
- Slow tests:
  ```bash
  poetry run pytest -m "slow and not gui_offscreen" --override-ini addopts= -q
  ```
- GUI tests:
  ```bash
  QT_QPA_PLATFORM=offscreen poetry run pytest -n auto -m gui_offscreen --override-ini addopts= -q
  ```
- Every test must run in a CI job, or carry a marker of the "Run by hand" list; which job runs which marker is in `tests/README.md`. Check it after adding a marker or changing a job:
  ```bash
  poetry run python scripts/check_test_selection.py
  ```
- Scoped type checks:
  ```bash
  poetry run mypy src/core/database/connection.py src/core/database/helpers/firefox_cache_index.py src/core/app_version.py --ignore-missing-imports --no-error-summary
  ```

## Pull Request Expectations

- Keep changes focused and include tests for behavior changes.
- Update docs when user-facing behavior or workflows change.
- Ensure CI checks pass before requesting review.
- Use descriptive commit messages and link related issues.

## Release and Compliance Notes

Release builds must include required artifacts, checksums, and SBOM/license outputs. See:
- `.github/workflows/release.yml`
- `scripts/gen-sbom.sh`
