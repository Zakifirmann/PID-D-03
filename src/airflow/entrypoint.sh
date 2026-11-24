#!/bin/bash
set -euo pipefail

ADMIN_USER="${AIRFLOW_ADMIN_USER:-admin}"
ADMIN_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-changeme_airflow}"
DAG_ID="greenhouse_hourly_etl"
STARTUP_RUN_ID="startup_initial_load"

airflow db migrate

if ! airflow users list 2>/dev/null | grep -Eq "\\|[[:space:]]*${ADMIN_USER}[[:space:]]*\\|"; then
    airflow users create \
        --username "${ADMIN_USER}" \
        --password "${ADMIN_PASSWORD}" \
        --firstname "Greenhouse" \
        --lastname "Admin" \
        --role "Admin" \
        --email "admin@greenhouse.local"
fi

airflow dags reserialize
airflow dags unpause "${DAG_ID}"

if ! airflow dags list-runs -d "${DAG_ID}" -o plain 2>/dev/null | grep -q "${STARTUP_RUN_ID}"; then
    airflow dags trigger "${DAG_ID}" --run-id "${STARTUP_RUN_ID}"
fi

airflow scheduler &
SCHEDULER_PID=$!

airflow webserver --port 8080 &
WEBSERVER_PID=$!

cleanup() {
    kill -TERM "${SCHEDULER_PID}" "${WEBSERVER_PID}" 2>/dev/null || true
    wait "${SCHEDULER_PID}" "${WEBSERVER_PID}" 2>/dev/null || true
}
trap cleanup SIGTERM SIGINT

wait -n "${SCHEDULER_PID}" "${WEBSERVER_PID}"
EXIT_CODE=$?
cleanup
exit "${EXIT_CODE}"
