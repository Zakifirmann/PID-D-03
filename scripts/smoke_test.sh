#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

usage() {
    cat <<'EOF'
Usage: ./scripts/smoke_test.sh [OPTIONS]

Run Seam 3 end-to-end verification and ADR-0001 RAM audit.

Options:
  --clean-run                 Run `docker compose down -v && docker compose up --build -d` first
  --with-pytest               Also run `.venv/bin/pytest tests/ -v` (Seam 1 + Seam 2 + Seam 3)
  -h, --help                  Show this help message and exit

Forwarded Python options:
  --timeout-seconds N         Maximum wait per stage (default: 360)
  --poll-interval-seconds N   Poll interval in seconds (default: 5)
  --max-ram-gib X             ADR-0001 RAM budget in GiB (default: 5.0)
EOF
}

CLEAN_RUN=false
WITH_PYTEST=false
FORWARD_ARGS=()

for arg in "$@"; do
    case "${arg}" in
        --clean-run)
            CLEAN_RUN=true
            ;;
        --with-pytest)
            WITH_PYTEST=true
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            FORWARD_ARGS+=("${arg}")
            ;;
    esac
done

if [ ! -f ".env" ] && [ -f ".env.example" ]; then
    cp .env.example .env
fi

if [ "${CLEAN_RUN}" = true ]; then
    echo "=== Clean Run: docker compose down -v && docker compose up --build -d ==="
    docker compose down -v
    docker compose up --build -d
fi

if [ -x ".venv/bin/python" ]; then
    PYTHON_BIN=".venv/bin/python"
else
    PYTHON_BIN="python3"
fi

"${PYTHON_BIN}" -m src.testing.smoke_test "${FORWARD_ARGS[@]}"

if [ "${WITH_PYTEST}" = true ]; then
    echo ""
    echo "=== Running Full Pytest Suite (Seam 1 + Seam 2) ==="
    if [ -x ".venv/bin/pytest" ]; then
        .venv/bin/pytest tests/ -v
    else
        pytest tests/ -v
    fi
fi
