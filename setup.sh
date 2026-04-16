#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PYTHON_BIN=""
if command -v python3.11 >/dev/null 2>&1; then
  PYTHON_BIN="python3.11"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON_BIN="python3"
else
  echo "Error: Python 3 not found. Please install Python 3.11+."
  exit 1
fi

PYTHON_VERSION="$($PYTHON_BIN -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
PYTHON_MAJOR="${PYTHON_VERSION%.*}"
PYTHON_MINOR="${PYTHON_VERSION#*.}"

if [[ "$PYTHON_MAJOR" -ne 3 || "$PYTHON_MINOR" -lt 11 || "$PYTHON_MINOR" -gt 12 ]]; then
  echo "Error: Detected Python $PYTHON_VERSION from $PYTHON_BIN."
  echo "This project currently supports Python 3.11 or 3.12 for dependency compatibility."
  echo "Install Python 3.11, then re-run ./setup.sh."
  exit 1
fi

echo "[1/4] Creating virtual environment (.venv)..."
"$PYTHON_BIN" -m venv .venv

echo "[2/4] Activating virtual environment..."
source .venv/bin/activate

echo "[3/4] Upgrading pip..."
python -m pip install --upgrade pip

echo "[4/4] Installing dependencies (requirements-mac.txt)..."
pip install -r requirements-mac.txt

mkdir -p database/vector_store

echo
echo "Setup complete."
echo "Next: run ./start.sh"
