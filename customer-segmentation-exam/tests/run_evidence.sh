#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

db() {
    docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -P pager=off -U exam -d exam "$@"
}

if [[ "$(db -Atc 'SELECT count(*) FROM mart.snapshots')" != 0 ]]; then
    echo "Use a fresh Compose project for clean first-run evidence." >&2
    exit 1
fi

prefix="exam_$(date -u +%Y%m%dT%H%M%S)_$$"

await_dag() {
    for ((attempt = 0; attempt < 60; attempt++)); do
        if [[ "$(db -Atc "SELECT count(*) FROM dag WHERE dag_id = 'customer_segmentation'")" == 1 ]]; then
            return
        fi
        sleep 2
    done
    echo "Airflow did not register customer_segmentation." >&2
    return 1
}

run_case() {
    local run_id="$1" input="$2" expected="$3" state=""
    docker compose exec -T airflow airflow dags trigger customer_segmentation \
        --run-id "$run_id" --conf "{\"as_of\":\"2026-10-01\",\"input_file\":\"$input\"}" -o json
    for ((attempt = 0; attempt < 300; attempt++)); do
        state=$(db -Atc "SELECT state FROM dag_run WHERE run_id = '$run_id' AND dag_id = 'customer_segmentation'")
        if [[ "$state" == success || "$state" == failed ]]; then
            break
        fi
        sleep 2
    done
    printf 'Run %s finished with state %s\n' "$run_id" "$state"
    docker compose exec -T airflow airflow tasks states-for-dag-run customer_segmentation "$run_id"
    docker compose exec -T airflow sh -c \
        'find "/opt/airflow/logs/dag_id=customer_segmentation/run_id=$1" -type f -name "attempt=1.log" -print -exec cat {} +' \
        sh "$run_id"
    [[ "$state" == "$expected" ]]
    db -c "SELECT * FROM audit.runs WHERE run_id = '$run_id'"
    db -c "SELECT rule, violations FROM audit.checks WHERE run_id = '$run_id' ORDER BY rule"
    db < sql/verification.sql
}

first=evidence/run_01_success
repeat=evidence/run_02_repeat
failed=evidence/run_03_failure
experiment=evidence/sql_experiment
mkdir -p "$first" "$repeat" "$failed" "$experiment"
await_dag
python3 -m unittest discover -s tests -v 2>&1 | tee "$first/tests.txt"

run_case "${prefix}_success" orders.csv success 2>&1 | tee "$first/airflow_and_verification.txt"
db -At < tests/export_snapshot.sql > "$first/snapshot.json"
python3 tests/verify_evidence.py reference "$first/snapshot.json" | tee "$first/independent_customers.csv"
db < sql/segment_profiles.sql | tee "$first/segment_profiles.txt"
db < sql/retention.sql | tee "$first/retention.txt"

run_case "${prefix}_repeat" orders.csv success 2>&1 | tee "$repeat/airflow_and_verification.txt"
db -At < tests/export_snapshot.sql > "$repeat/snapshot.json"
python3 tests/verify_evidence.py repeat "$first/snapshot.json" "$repeat/snapshot.json" | tee "$repeat/comparison.txt"

python3 tests/make_conflict.py | tee "$failed/injected_row.txt"
run_case "${prefix}_failure" orders_conflict.csv failed 2>&1 | tee "$failed/airflow_and_verification.txt"
[[ "$(db -Atc "SELECT violations FROM audit.checks WHERE run_id = '${prefix}_failure'
              AND rule = 'conflicting_order_id'")" == 1 ]]
[[ "$(db -Atc "SELECT state FROM task_instance WHERE dag_id = 'customer_segmentation'
               AND run_id = '${prefix}_failure' AND task_id = 'publish_results'")" == upstream_failed ]]
[[ "$(db -Atc "SELECT run_id FROM mart.snapshots WHERE as_of = DATE '2026-10-01'")" == "${prefix}_repeat" ]]
db -At < tests/export_snapshot.sql > "$failed/snapshot.json"
python3 tests/verify_evidence.py failure "$repeat/snapshot.json" "$failed/snapshot.json" | tee "$failed/comparison.txt"

db < sql/performance.sql | tee "$experiment/plans.txt"
python3 tests/verify_evidence.py plans "$experiment/plans.txt" | tee "$experiment/timings.csv"
