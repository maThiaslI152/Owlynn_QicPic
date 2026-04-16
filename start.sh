#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

MODE="${1:-native}"

if [[ "$MODE" == "podman" ]]; then
  echo "Starting Podman UI..."
  podman compose up --build
  exit 0
fi

if [[ ! -d ".venv" ]]; then
  echo "No .venv found. Run ./setup.sh first."
  exit 1
fi

source .venv/bin/activate

echo "Starting Streamlit (native mode)..."
exec streamlit run app.py --server.port 8501 --server.address 0.0.0.0
