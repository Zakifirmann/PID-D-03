#!/bin/bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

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
