import hashlib
import json
import math
from collections import Counter
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task

from src import ingestion, publication, validation

METRICS = ("recency", "frequency", "monetary", "october_orders", "october_revenue")
OFFICIAL_SHA = "0b9f286492fec4d1a38f6b74a810545229c26aa9c2cb126621e58a68ce738507"


def result_path(run_id):
    token = hashlib.sha256(run_id.encode()).hexdigest()
    return Path(f"/opt/airflow/segmentation-work/{token}/result.json")


with DAG(
    dag_id="customer_segmentation",
    description="Exam orders, Spark RFM and K-means, and atomic PostgreSQL publication",
    start_date=pendulum.datetime(2026, 7, 3, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "as_of": Param("2026-10-01", type="string", format="date"),
        "input_file": Param("orders.csv", enum=["orders.csv", "orders_conflict.csv"]),
    },
) as dag:
    @task
    def ingest():
        ctx = get_current_context()
        start, as_of, end = ingestion.windows(ctx["params"]["as_of"])
        filename = ctx["params"]["input_file"]
        version, header, rows = ingestion.read_source(Path("/opt/airflow/project/data") / filename)
        publication.load_raw(ctx["run_id"], as_of, version, rows)
        print(f"Raw rows={len(rows)}, SHA-256={version}, training=[{start},{as_of}), evaluation=[{as_of},{end})")
        return {"run_id": ctx["run_id"], "start": start, "as_of": as_of, "end": end,
                "header": header, "version": version, "raw_rows": len(rows)}

    @task
    def validate_ods(run):
        cleaned, checks, duplicates, conflicts = validation.validate_orders(
            run["header"], publication.raw_records(run["run_id"])
        )
        if run["version"] == OFFICIAL_SHA:
            checks["official_raw_row_count"] = abs(run["raw_rows"] - 42_878)
            checks["official_ods_row_count"] = abs(len(cleaned) - 42_778)
        publication.save_checks(run["run_id"], checks)
        if conflicts:
            print(f"Conflicting IDs and CSV values: {conflicts}")
        validation.require_pass(checks)
        publication.load_ods(run["run_id"], cleaned, duplicates)
        print(f"ODS rows={len(cleaned)}, exact duplicates removed={duplicates}")

    @task
    def build_dds(run):
        publication.build_dds(run["run_id"])

    @task
    def spark_segment(run):
        from pyspark.sql import SparkSession
        from src.clustering import PARTITIONS, fit_models, standardize
        from src.rfm import calculate_rfm, october_behavior

        spark = (SparkSession.builder.master("local[2]").appName("Exam RFM")
                 .config("spark.driver.memory", "1g")
                 .config("spark.sql.shuffle.partitions", PARTITIONS)
                 .config("spark.sql.adaptive.enabled", "false")
                 .config("spark.ui.enabled", "false").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        try:
            orders = spark.createDataFrame(
                publication.fetch_dds(run["run_id"]),
                "customer_id long, order_date string, amount_rub long, status string",
            ).cache()
            rfm = calculate_rfm(orders, run["start"], run["as_of"]).cache()
            vectors, scaling = standardize(rfm)
            vectors = vectors.cache()
            vectors.count()
            winner, models, assignments = fit_models(vectors)
            comparison = october_behavior(orders, run["as_of"], run["end"])
            customers = (rfm.join(assignments, "customer_id").join(comparison, "customer_id", "left")
                         .fillna(0, subset=["october_orders", "october_revenue"]).orderBy("customer_id"))
            rows = [row.asDict() for row in customers.collect()]
        finally:
            spark.stop()
        publication.save_rfm(run["run_id"], rows)
        path = result_path(run["run_id"])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"winner": winner, "models": models, "scaling": scaling,
                                    "customers": rows}, allow_nan=False))
        print(f"PySpark customers={len(rows)}, scaling={scaling}, model metrics={models}")

    @task
    def quality_gate(run):
        result = json.loads(result_path(run["run_id"]).read_text())
        rows, models = result["customers"], result["models"]
        expected = publication.reference_metrics(run)
        actual = {row["customer_id"]: tuple(row[key] for key in METRICS) for row in rows}
        selected = [model for model in models if model["selected"]]
        labels = Counter(row["prediction"] for row in rows)
        selected_sizes = selected[0]["sizes"] if len(selected) == 1 else []
        checks = {
            "mart_unique_customer_key": len(rows) - len(actual),
            "exact_cohort_membership": len(actual.keys() ^ expected.keys()),
            "rfm_and_october_values": sum(actual[key] != expected[key] for key in actual.keys() & expected.keys()),
            "monetary_total": int(sum(row["monetary"] for row in rows) != sum(x[2] for x in expected.values())),
            "exactly_one_selected_model": abs(len(selected) - 1),
            "selected_cluster_count": abs(len(labels) - result["winner"]),
            "selected_cluster_sizes": int(dict(labels) != dict(enumerate(selected_sizes))),
            "both_model_variants": int(sorted(model["k"] for model in models) != [2, 4]),
            "model_metrics_and_sizes": sum(
                not (math.isfinite(model["sse"]) and model["sse"] >= 0
                     and -1 <= model["silhouette"] <= 1
                     and len(model["sizes"]) == model["k"] and min(model["sizes"]) > 0
                     and sum(model["sizes"]) == len(expected))
                for model in models
            ),
        }
        if run["version"] == OFFICIAL_SHA:
            checks["official_cohort_count"] = abs(len(actual) - 4_952)
        publication.save_checks(run["run_id"], checks)
        validation.require_pass(checks)

    @task
    def publish_results(run):
        publication.publish(run, json.loads(result_path(run["run_id"]).read_text()))

    run = ingest()
    validate_ods(run) >> build_dds(run) >> spark_segment(run) >> quality_gate(run) >> publish_results(run)
