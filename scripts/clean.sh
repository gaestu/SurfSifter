#!/bin/bash
# Clean generated artifacts from worktree
# Usage: ./scripts/clean.sh [--all] [--build] [--venv] [--logs]
#   --all    Remove everything including .venv, dist and logs
#   --build  Remove dist/ (release builds)
#   --venv   Remove .venv/ (virtual environment)
#   --logs   Remove logs/ (the application log, processing.log, when the
#            program is started from the source tree)
set -e

cd "$(dirname "$0")/.."

# Safe by default: only caches
echo "Cleaning cache artifacts..."
rm -rf .pytest_cache/ __pycache__/
find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
find . -type f -name "*.pyc" -delete 2>/dev/null || true

# Optional: build artifacts
if [[ "$*" == *"--build"* ]] || [[ "$*" == *"--all"* ]]; then
    echo "Cleaning build artifacts (dist/)..."
    rm -rf dist/
fi

# Optional: virtual environment
if [[ "$*" == *"--venv"* ]] || [[ "$*" == *"--all"* ]]; then
    echo "Cleaning virtual environment (.venv/)..."
    rm -rf .venv/
fi

# Optional: application log
if [[ "$*" == *"--logs"* ]] || [[ "$*" == *"--all"* ]]; then
    echo "Removing the application log (logs/)..."
    rm -rf logs/
elif [[ -d logs ]]; then
    echo "Kept logs/ (the application log); --logs removes it."
fi

echo "Done."
