import argparse
import json
import math
import os
import platform
import sys
from statistics import median
from time import perf_counter

import numpy as np
from pyspark.ml.classification import LogisticRegression
from pyspark.sql import functions as F

from src import distributed_logreg as sgd
from src import train_random_forest as forest
from src.data import FEATURES, bucket, describe_test_ids, generate, prepare, split_data
from src.evaluate import quality, scored, time_predictions
from src.settings import ROOT, load_config, save_csv, save_json, start_spark


METHODS = ("sgd", "spark_lr", "forest")


def train_model(method, train, blocks, monitor, config, params):
    if method == "sgd":
        weights, history, best_iteration, reason = sgd.fit(blocks, monitor, config, params)
        details = {
            "coefficients": dict(zip(FEATURES, weights[:-1].tolist())),
            "intercept": float(weights[-1]),
            "best_iteration": best_iteration,
            "iterations": len(history),
            "stop_reason": reason,
        }
        return lambda frame: sgd.predict(frame, weights), details, history

    if method == "spark_lr":
        model = LogisticRegression(standardization=False, **params).fit(train)
        weights = model.coefficients.toArray()
        if not np.isfinite(weights).all() or not math.isfinite(model.intercept):
            raise FloatingPointError("Spark LogisticRegression returned non-finite parameters")
        details = {
            "coefficients": dict(zip(FEATURES, weights.tolist())),
            "intercept": model.intercept,
            "iterations": model.summary.totalIterations,
        }
    else:
        model = forest.fit(train, params, config["seed"])
        details = forest.describe(model)
    return lambda frame: scored(model, frame), details, None


def experiment(method, parts, profile, spark, config, out):
    train, validation = parts["train"], parts["validation"]
    blocks = monitor = None
    preparation = 0.0
    if method == "sgd":
        start = perf_counter()
        blocks = sgd.make_blocks(train)
        blocks.count()
        monitor = validation.where(bucket("monitor", config["sgd"]["monitor_modulus"]) == 0)
        monitor = monitor.select(*FEATURES, "label").cache()
        monitor_rows = monitor.count()
        preparation = perf_counter() - start
        print(f"SGD monitor rows: {monitor_rows:,}", flush=True)
        grid = config["sgd"]["grid"]
    elif method == "spark_lr":
        grid = [config["spark_lr"] | {"regParam": config["sgd"]["grid"][0]["l2"], "elasticNetParam": 0.0}]
    else:
        grid = list(forest.parameter_grid(config))

    try:
        trials = []
        chosen = None
        tuning_start = perf_counter()
        for params in grid:
            start = perf_counter()
            predict, details, history = train_model(method, train, blocks, monitor, config, params)
            fit_time = perf_counter() - start
            metrics = quality(predict(validation), config)
            total_time = perf_counter() - start
            trial = {
                "parameters": params, "validation": metrics, "fit_seconds": fit_time,
                "trial_seconds": total_time, "details": details,
            }
            trials.append(trial)
            score = metrics[config["selection_metric"]]
            if chosen is None or score > chosen["validation"][config["selection_metric"]]:
                chosen = trial
                if history:
                    save_csv(out / "learning_curve.csv", history)
            save_json(out / f"{method}_trials.json", trials)
            print(f"{method} {params}: validation PR-AUC {score:.5f}, fit {fit_time:.2f}s", flush=True)
        tuning_seconds = perf_counter() - tuning_start if len(grid) > 1 else 0.0
        return {
            "chosen": chosen,
            "tuning_seconds": tuning_seconds,
            "method_preparation_seconds": preparation,
            "trials": len(trials),
            "monitor_rows": monitor_rows if method == "sgd" else None,
        }, blocks, monitor
    except Exception:
        if blocks is not None:
            blocks.unpersist(blocking=True)
            monitor.unpersist(blocking=True)
        raise


def final_runs(method, parts, profile, spark, config, out, selection, blocks, monitor):
    params = selection["chosen"]["parameters"]
    test = parts["test"]
    test_profile = profile["splits"]["test"]
    measurements = []
    context = spark.sparkContext
    for repeat in range(1, config["repeats"] + 1):
        group = f"{method}-final-{repeat}"
        context.setJobGroup(group, f"HW06 {method} final fit, repeat {repeat}")
        start = perf_counter()
        try:
            predict, details, _ = train_model(method, parts["train"], blocks, monitor, config, params)
            fit_time = perf_counter() - start
        finally:
            context.setLocalProperty("spark.jobGroup.id", None)
            context.setLocalProperty("spark.job.description", None)
        if method == "forest" and repeat == 1:
            save_csv(out / "forest_stages.csv", forest.capture_stages(context, group))

        prediction_time, metrics = time_predictions(
            predict(test), test_profile["rows"], config, repeat == 1
        )
        if repeat == 1:
            test_metrics, model_details = metrics, details
        measurements.append({
            "method": method, "repeat": repeat, "fit_seconds": fit_time,
            "prediction_seconds": prediction_time,
            "tuning_seconds": selection["tuning_seconds"],
        })
        save_csv(out / f"{method}_measurements.csv", measurements)
        print(f"{group}: fit {fit_time:.2f}s, prediction {prediction_time:.2f}s", flush=True)

    save_json(out / f"{method}_metrics.json", selection | {
        "parameters": params,
        "model": model_details,
        "test": test_metrics,
        "test_id_sum": test_profile["id_sum"],
        "test_id_fingerprint": test_profile["id_fingerprint"],
        "configuration": config,
        "fit_median_seconds": median(row["fit_seconds"] for row in measurements),
        "prediction_median_seconds": median(row["prediction_seconds"] for row in measurements),
    })


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", choices=("prepare", "verify", *METHODS))
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    config = load_config()
    out = ROOT / "results"
    if args.smoke:
        config.update(rows=20_000, repeats=1, partitions=4, cores=2, driver_memory="1g")
        config["sgd"]["max_iter"] = 4
        out = out / "smoke"
    if args.only == "verify":
        saved = json.loads((out / "metrics.json").read_text())
        config = saved["models"]["sgd"]["configuration"]
    out.mkdir(exist_ok=True, parents=True)
    spark = start_spark(config)
    try:
        if args.only == "verify":
            test = split_data(generate(spark, config))["test"]
            identity = describe_test_ids(test)
            if any(saved["test_split"].get(key) != value for key, value in identity.items()):
                raise ValueError("Regenerated test IDs differ from the saved test identity")
            print(json.dumps(identity, indent=2))
            return
        parts, profile = prepare(spark, config)
        save_json(out / "data_profile.json", profile)
        save_json(out / "environment.json", {
            "spark": spark.version, "java": spark._jvm.java.lang.System.getProperty("java.version"),
            "python": sys.version.split()[0], "platform": platform.platform(),
            "master": spark.sparkContext.master, "executor_processes": 1,
            "python_task_slots": config["cores"], "driver_memory": config["driver_memory"],
            "partitions": config["partitions"], "spark_ui": spark.sparkContext.uiWebUrl,
            "openblas_threads": os.environ.get("OPENBLAS_NUM_THREADS"),
        })
        print(f"Prepared {profile['rows']:,} rows. Spark UI: {spark.sparkContext.uiWebUrl}", flush=True)
        if args.only == "prepare":
            return

        methods = [args.only] if args.only else METHODS
        selections = {}
        for method in methods:
            selections[method] = experiment(method, parts, profile, spark, config, out)
        # Every configuration is fixed before the first model scores the test split.
        for method in methods:
            selection, blocks, monitor = selections[method]
            try:
                final_runs(method, parts, profile, spark, config, out, selection, blocks, monitor)
            finally:
                if blocks is not None:
                    blocks.unpersist(blocking=True)
                    monitor.unpersist(blocking=True)
        if not args.only:
            from src.report import build_report

            build_report(out)
        print(f"Finished. Results: {out.relative_to(ROOT)}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
