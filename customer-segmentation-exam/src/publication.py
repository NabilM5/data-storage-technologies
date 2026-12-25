import os
from contextlib import closing, contextmanager

import psycopg2
from psycopg2.extras import Json, execute_values

from src.validation import require_pass


@contextmanager
def transaction():
    with closing(psycopg2.connect(
        host=os.environ["EXAM_DB_HOST"], dbname=os.environ["EXAM_DB_NAME"],
        user=os.environ["EXAM_DB_USER"], password=os.environ["EXAM_DB_PASSWORD"],
    )) as connection, connection, connection.cursor() as cursor:
        yield cursor


def save_checks(run_id, checks):
    with transaction() as cursor:
        execute_values(cursor, """
            INSERT INTO audit.checks VALUES %s
            ON CONFLICT (run_id, rule) DO UPDATE SET violations = excluded.violations
        """, [(run_id, rule, count) for rule, count in checks.items()])
    print(f"Violation counts {checks}")


def load_raw(run_id, as_of, version, rows):
    with transaction() as cursor:
        cursor.execute("""
            INSERT INTO audit.runs (run_id, as_of, data_version, raw_rows) VALUES (%s,%s,%s,%s)
            ON CONFLICT (run_id) DO NOTHING
        """, (run_id, as_of, version, len(rows)))
        cursor.execute("SELECT data_version, as_of::text FROM audit.runs WHERE run_id = %s", (run_id,))
        if cursor.fetchone() != (version, as_of):
            raise ValueError("This Airflow run already recorded a different input")
        cursor.execute("DELETE FROM raw.orders WHERE run_id = %s", (run_id,))
        execute_values(cursor, "INSERT INTO raw.orders VALUES %s",
                       [(run_id, number, Json(row)) for number, row in enumerate(rows, 1)])


def raw_records(run_id):
    with transaction() as cursor:
        cursor.execute("SELECT fields FROM raw.orders WHERE run_id = %s ORDER BY row_number", (run_id,))
        return [row[0] for row in cursor]


def load_ods(run_id, rows, duplicates):
    with transaction() as cursor:
        cursor.execute("DELETE FROM ods.orders WHERE run_id = %s", (run_id,))
        execute_values(cursor, "INSERT INTO ods.orders VALUES %s", [(run_id, *row) for row in rows])
        cursor.execute("UPDATE audit.runs SET ods_rows = %s, exact_duplicates = %s WHERE run_id = %s",
                       (len(rows), duplicates, run_id))


def build_dds(run_id):
    with transaction() as cursor:
        cursor.execute("DELETE FROM dds.orders WHERE run_id = %s", (run_id,))
        cursor.execute("DELETE FROM dds.customers WHERE run_id = %s", (run_id,))
        cursor.execute("""
            INSERT INTO dds.customers SELECT DISTINCT run_id, customer_id
            FROM ods.orders WHERE run_id = %s
        """, (run_id,))
        cursor.execute("INSERT INTO dds.orders SELECT * FROM ods.orders WHERE run_id = %s", (run_id,))
        cursor.execute("""
            SELECT count(*) FROM dds.orders o LEFT JOIN dds.customers c USING (run_id, customer_id)
            WHERE o.run_id = %s AND c.customer_id IS NULL
        """, (run_id,))
        violations = cursor.fetchone()[0]
    checks = {"dds_orphan_orders": violations}
    save_checks(run_id, checks)
    require_pass(checks)


def fetch_dds(run_id):
    with transaction() as cursor:
        cursor.execute("""
            SELECT customer_id, order_date::text, amount_rub, status
            FROM dds.orders WHERE run_id = %s ORDER BY order_id
        """, (run_id,))
        return cursor.fetchall()


def save_rfm(run_id, rows):
    with transaction() as cursor:
        cursor.execute("DELETE FROM staging.rfm_features WHERE run_id = %s", (run_id,))
        execute_values(cursor, "INSERT INTO staging.rfm_features VALUES %s",
                       [(run_id, row["customer_id"], row["recency"], row["frequency"], row["monetary"])
                        for row in rows])


def reference_metrics(run):
    with transaction() as cursor:
        cursor.execute("""
            WITH training AS (
                SELECT customer_id, %s::date - max(order_date) AS recency,
                       count(*) AS frequency, sum(amount_rub) AS monetary
                FROM ods.orders WHERE run_id = %s AND status = 'paid'
                  AND order_date >= %s AND order_date < %s GROUP BY customer_id
            ), october AS (
                SELECT customer_id, count(*) AS orders, sum(amount_rub) AS revenue
                FROM ods.orders WHERE run_id = %s AND status = 'paid'
                  AND order_date >= %s AND order_date < %s GROUP BY customer_id
            )
            SELECT customer_id, recency, frequency, monetary,
                   coalesce(orders, 0), coalesce(revenue, 0)
            FROM training LEFT JOIN october USING (customer_id)
        """, (run["as_of"], run["run_id"], run["start"], run["as_of"],
              run["run_id"], run["as_of"], run["end"]))
        return {key: tuple(int(value) for value in metrics) for key, *metrics in cursor}


def publish(run, result):
    from src.clustering import MODEL_VERSION

    as_of = run["as_of"]
    with transaction() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(%s::date - DATE '2000-01-01')", (as_of,))
        for table in ("customer_segments", "cluster_sizes", "model_metrics", "snapshots"):
            cursor.execute(f"DELETE FROM mart.{table} WHERE as_of = %s", (as_of,))
        cursor.execute("INSERT INTO mart.snapshots VALUES (%s,%s,%s,%s,%s)",
                       (as_of, run["run_id"], run["version"], MODEL_VERSION, Json(result["scaling"])))
        models = result["models"]
        execute_values(cursor, "INSERT INTO mart.model_metrics VALUES %s", [
            (as_of, m["k"], Json(m["params"]), m["sse"], m["silhouette"], m["selected"]) for m in models
        ])
        execute_values(cursor, "INSERT INTO mart.cluster_sizes VALUES %s", [
            (as_of, m["k"], label, size) for m in models for label, size in enumerate(m["sizes"])
        ])
        execute_values(cursor, "INSERT INTO mart.customer_segments VALUES %s", [
            (as_of, row["customer_id"], result["winner"], row["prediction"], row["recency"],
             row["frequency"], row["monetary"], row["october_orders"], row["october_revenue"])
            for row in result["customers"]
        ])
    print(f"Published {len(result['customers'])} customers for {as_of}, winning k={result['winner']}")
