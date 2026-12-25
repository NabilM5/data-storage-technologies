# Customer segmentation exam

**Author** — Nabil Mouhamech

The project implements the HSE MIEM exam **Построение хранилища данных и сегментация покупателей**. A manually triggered Airflow DAG imports orders, builds the PostgreSQL warehouse layers, trains two PySpark models, and publishes SQL-ready October retention and revenue data.

## Environment and reproduction

The Docker image uses Airflow 3.3.2, Python 3.12, Java 17, PySpark 4.0.1, and psycopg2-binary 2.9.10. PostgreSQL runs in its own 16.9 container. Use Docker Compose and Python 3 on the host. The Airflow UI is bound to the local machine.

From this directory, use a fresh Compose project name and a free port to reproduce the archived evidence. Set the database password once per project and keep the same value for the life of its PostgreSQL volume.

```bash
export COMPOSE_PROJECT_NAME=customer-segmentation-exam-check
export EXAM_AIRFLOW_PORT=8098
export EXAM_DB_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
docker compose up -d --build --wait
bash tests/run_evidence.sh
```

The evidence script generates `data/orders_conflict.csv` for the failure scenario and writes task statuses, task logs, SQL results, comparison checks and query plans under `evidence/`. Run `python3 tests/make_conflict.py` to recreate the bad input on its own. Use `docker compose down` to stop the stack and retain its database volume.

Airflow is available at [localhost:8098](http://localhost:8098) for the example above. The default project in the Compose file uses [localhost:8097](http://localhost:8097).

## Input and run parameters

The submission includes the original `data/orders.csv` downloaded through the exam PDF. Its SHA-256 is `0b9f286492fec4d1a38f6b74a810545229c26aa9c2cb126621e58a68ce738507`. [Official CSV source](https://drive.google.com/file/d/1IFpgz4VHfjkO2mfzl8IgB8BPREAle7iU/view)

The DAG receives `as_of=2026-10-01`. It derives the 90-day training window `[2026-07-03, 2026-10-01)` and 31-day evaluation window `[2026-10-01, 2026-11-01)`. Features and October metrics use paid orders. PostgreSQL keeps the latest successful publication for each slice. A failed run retains its Raw records and quality counters.

To launch the regular run alone, run this command once the DAG appears in Airflow.

```bash
docker compose exec -T airflow airflow dags trigger customer_segmentation \
  --conf '{"as_of":"2026-10-01","input_file":"orders.csv"}'
```

## Verify the published slice

[The verification summary](sql/verification_summary.sql) returns the snapshot, both models' metrics, and the selected model's recorded and actual customer counts per segment in one JSON result. It returns zero rows if the date has no published snapshot.

```bash
docker compose exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -v as_of=2026-10-01 \
  -U exam -d exam < sql/verification_summary.sql
```

For separate tables, omit `-At` and use [detailed verification](sql/verification.sql), [segment profiles](sql/segment_profiles.sql), or [October retention](sql/retention.sql). The experiment in `sql/performance.sql` works on a temporary copy of the selected slice. It compares the same answer and saves three warmed plans per variant.

| Evidence | Contents |
|---|---|
| [Run 1](evidence/run_01_success/airflow_and_verification.txt) | Initial publication, task states, data quality counters, and model results |
| [Independent customer check](evidence/run_01_success/independent_customers.csv) | Direct CSV calculations for three customers including one with zero October purchases |
| [Run 2](evidence/run_02_repeat/airflow_and_verification.txt) | Repeat run and [publication comparison](evidence/run_02_repeat/comparison.txt) after accounting for segment ID permutations |
| [Run 3](evidence/run_03_failure/airflow_and_verification.txt) | Failure run, [injected record](evidence/run_03_failure/injected_row.txt), and [exact mart comparison](evidence/run_03_failure/comparison.txt) |
| [SQL experiment](evidence/sql_experiment/plans.txt) | Six measured plans, equality of query answers, and [timings and medians](evidence/sql_experiment/timings.csv) |
| [Exam report](report.md) | Architecture, measured results, and recommendation |

The Compose and TaskFlow setup follows HW02, the execution-plan experiment follows HW03, and the Spark partitioning and model evaluation approach follows HW05. The implementation uses Spark ML's KMeans for this exam.

## Screenshot evidence

### Environment and run summary

![Airflow and PostgreSQL containers are healthy](evidence/screenshots/01_environment.png)

![Airflow run summary showing two successful runs and one intentional failure](evidence/screenshots/00_run_summary.png)

### Initial publication and model verification

![All six Airflow tasks succeeded in the initial run](evidence/screenshots/02_airflow_success.png)

![Model scores, cluster sizes, and published totals](evidence/screenshots/03_models_and_checks.png)

![Independent CSV calculations match the published values for all three customers](evidence/screenshots/04_independent_customers.png)

### Repeat and intentional failure

![The repeat run reproduced the publication for 4,952 customers](evidence/screenshots/05_repeat.png)

![Airflow stopped the intentional failure run at ODS validation and blocked publication](evidence/screenshots/06_airflow_failure.png)

![The terminal shows the conflicting order and confirms that the published snapshot stayed identical](evidence/screenshots/07_publication_protected.png)

### SQL analysis and performance

![Segment profiles, October retention, and revenue per customer](evidence/screenshots/08_sql_analysis.png)

![Three SQL measurements per plan and their median execution times](evidence/screenshots/09_sql_performance.png)

![PostgreSQL returned the same values before and after the index](evidence/screenshots/10_sql_answers_equal.png)
