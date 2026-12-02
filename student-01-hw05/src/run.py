import argparse
import csv
import json
import math
import os
import platform
import subprocess
import sys
from statistics import median
from threading import Event, Thread
from time import perf_counter

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.sql import functions as F

from src.data import FEATURE_NAMES, prepare, write_control
from src.kmeans import distributed_stats, fit, make_blocks, predict, squared_distance
from src.settings import ROOT, load_config, start_spark


def save_json(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def save_csv(path, rows):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def tree_rss_mib():
    output = subprocess.check_output(["ps", "-axo", "pid=,ppid=,rss="], text=True)
    processes = [tuple(map(int, line.split())) for line in output.splitlines()]
    family = {os.getpid()}
    while True:
        new_family = family | {pid for pid, ppid, _ in processes if ppid in family}
        if new_family == family:
            return sum(rss for pid, _, rss in processes if pid in family) / 1024
        family = new_family


class PeakMemory:
    def __enter__(self):
        self.baseline = self.peak = tree_rss_mib()
        self.done = Event()
        self.thread = Thread(target=self.sample)
        self.thread.start()
        return self

    def sample(self):
        while not self.done.wait(0.1):
            self.peak = max(self.peak, tree_rss_mib())

    def __exit__(self, *_):
        self.done.set()
        self.thread.join()
        self.peak = max(self.peak, tree_rss_mib())


def custom_fit(blocks, n, k, seed, config, init="plus_plus"):
    return fit(
        blocks, n, k, seed, init,
        max_iter=config["max_iter"], tol=config["tol"],
        wcss_tol=config["wcss_relative_tolerance"],
    )


def silhouette(predictions):
    if predictions.select("prediction").distinct().limit(2).count() < 2:
        return None
    return ClusteringEvaluator(distanceMeasure="squaredEuclidean").evaluate(predictions)


def study(working, evaluation, config, out):
    subset = working.where(
        F.pmod(F.xxhash64("id", F.lit(config["sample_seed"])), F.lit(100))
        < config["study_percent"]
    )
    n = subset.count()
    blocks = make_blocks(subset)
    blocks.count()
    rows = []
    candidates = config["silhouette_candidates"]
    try:
        for k in config["k_values"]:
            seeds = config["seeds"] if k in candidates else [config["summary_seed"]]
            for init in ("plus_plus", "random") if k == candidates[0] else ("plus_plus",):
                for seed in seeds:
                    start = perf_counter()
                    model = custom_fit(blocks, n, k, seed, config, init)
                    seconds = perf_counter() - start
                    stats = distributed_stats(blocks, model.centers)
                    cost = sum(part[2] for part in stats.values())
                    score = silhouette(predict(evaluation, model.centers)) if k in candidates else None
                    rows.append({
                        "n": n, "k": k, "init": init, "seed": seed, "WCSS": cost,
                        "iterations": len(model.history), "fit_seconds": seconds,
                        "silhouette": score, "stop_reason": model.reason,
                    })
                    print(f"Study k={k} {init} seed={seed}: WCSS={cost:.3f}", flush=True)
    finally:
        blocks.unpersist(blocking=True)
    save_csv(out / "study.csv", rows)

    elbow = [
        row for row in rows if row["init"] == "plus_plus" and row["seed"] == config["summary_seed"]
    ]
    save_csv(out / "elbow.csv", elbow)
    plot_elbow(elbow, out / "elbow.png")
    return max(candidates, key=lambda k: median(
        row["silhouette"] for row in rows
        if row["init"] == "plus_plus" and row["k"] == k and row["silhouette"] is not None
    ))


def plot_elbow(rows, path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(6, 3.5), layout="constrained")
    ax.plot([row["k"] for row in rows], [row["WCSS"] for row in rows], marker="o")
    ax.set(xlabel="Number of clusters (k)", ylabel="WCSS", title="K-Means elbow")
    ax.set_xticks([row["k"] for row in rows])
    ax.grid(alpha=0.25)
    fig.savefig(path, dpi=140)
    plt.close(fig)


def mllib_cost(predictions, centers):
    table = F.array(*[F.array(*[F.lit(float(x)) for x in center]) for center in centers])
    assigned = F.get(table, F.col("prediction"))
    return predictions.withColumn("squared_distance", squared_distance(F.col("values"), assigned))


def measure(method, working, evaluation, blocks, profile, config, k, seed,
            phase, prep_seconds, block_seconds):
    n = profile["rows"]
    with PeakMemory() as memory:
        start = perf_counter()
        if method == "custom":
            model = custom_fit(blocks, n, k, seed, config)
            centers = model.centers
            iterations = len(model.history)
        else:
            model = KMeans(
                k=k, seed=seed, maxIter=config["max_iter"], tol=config["tol"],
                initMode="k-means||",
            ).fit(working)
            centers = model.clusterCenters()
            iterations = model.summary.numIter
        fit_seconds = perf_counter() - start

        start = perf_counter()
        if method == "custom":
            predictions = predict(working, centers)
        else:
            predictions = mllib_cost(model.transform(working), centers)
        # The aggregate forces Spark to evaluate the assignments and the objective.
        summary = predictions.agg(
            F.count("prediction").alias("rows"), F.sum("squared_distance").alias("cost")
        ).first()
        prediction_seconds = perf_counter() - start
    if summary.rows != n or summary.cost is None:
        raise RuntimeError("benchmark did not score every input row")
    evaluation_predictions = (
        predict(evaluation, centers) if method == "custom" else model.transform(evaluation)
    )
    row = {
        "phase": phase, "method": method, "seed": seed,
        "n": n, "d": profile["dimensions"], "k": k, "partitions": profile["partitions"],
        "max_iter": config["max_iter"], "tol": config["tol"],
        "iterations": iterations, "WCSS": summary.cost,
        "silhouette": silhouette(evaluation_predictions),
        "shared_preparation_seconds": prep_seconds,
        "method_preparation_seconds": block_seconds if method == "custom" else 0.0,
        "fit_seconds": fit_seconds, "prediction_seconds": prediction_seconds,
        "baseline_rss_mib": round(memory.baseline, 1), "peak_rss_mib": round(memory.peak, 1),
    }
    print(
        f"{phase} {method} seed={seed}: WCSS={summary.cost:.3f}, "
        f"fit={fit_seconds:.3f}s, predict={prediction_seconds:.3f}s", flush=True
    )
    return row, model


def save_model(out, model, row, blocks, profile):
    stats = distributed_stats(blocks, model.centers)
    statistics = profile["feature_statistics_after_clipping"]
    clusters = []
    for cluster, center in enumerate(model.centers):
        count, _, cost = stats[cluster]
        clusters.append({
            "cluster": cluster, "count": count, "WCSS": cost,
            "rms_radius_scaled": (cost / count) ** 0.5 if count else None,
            "center_raw_units": {
                name: value * (statistics[name]["std"] or 1.0) + statistics[name]["mean"]
                for name, value in zip(FEATURE_NAMES, center)
            },
        })
    save_csv(out / "history.csv", model.history)
    save_json(out / "centers.json", {
        "seed": row["seed"], "k": row["k"], "stop_reason": model.reason,
        "initial_centers": model.initial_centers, "centers": model.centers,
        "final_WCSS": sum(group["WCSS"] for group in clusters),
        "feature_order": list(FEATURE_NAMES), "clusters": clusters,
    })


def benchmark(working, evaluation, profile, config, k, prep_seconds, out):
    start = perf_counter()
    blocks = make_blocks(working)
    blocks.count()
    block_seconds = perf_counter() - start
    rows = []
    try:
        for repeat, seed in enumerate([config["summary_seed"], *config["seeds"]]):
            phase = "warmup" if repeat == 0 else "measured"
            methods = ("custom", "mllib") if repeat % 2 == 0 else ("mllib", "custom")
            for method in methods:
                row, model = measure(
                    method, working, evaluation, blocks, profile, config, k, seed,
                    phase, prep_seconds, block_seconds,
                )
                rows.append(row)
                save_csv(out / "raw_measurements.csv", rows)
                if method == "custom" and phase == "measured" and seed == config["summary_seed"]:
                    save_model(out, model, row, blocks, profile)
    finally:
        blocks.unpersist(blocking=True)


def main():
    parser = argparse.ArgumentParser()
    options = parser.add_mutually_exclusive_group()
    options.add_argument("--smoke", action="store_true", help="quick run into results/smoke")
    options.add_argument("--predict", action="store_true", help="rebuild full Parquet assignments")
    args = parser.parse_args()
    config = load_config()
    out = ROOT / "results"
    if args.smoke:
        out = out / "smoke"
        config.update(train_rows=5000, study_percent=50, k_values=[3, 4, 5], seeds=[11])
    out.mkdir(parents=True, exist_ok=True)

    spark = start_spark(config["cores"], config["partitions"], config["driver_memory"])
    try:
        working, evaluation, profile, preparation = prepare(spark, config)
        print(f"Prepared {profile['rows']:,} rows in {preparation:.3f}s", flush=True)
        if args.predict:
            saved_profile = json.loads((out / "data_profile.json").read_text())
            for key in ("rows", "dimensions", "data_seed", "data_config_sha256"):
                if saved_profile[key] != profile[key]:
                    raise ValueError(f"current {key} differs from the saved full run")
            model = json.loads((out / "centers.json").read_text())
            path = str(out / "predictions.parquet")
            predict(working, model["centers"]).select("id", "prediction", "squared_distance").write.mode(
                "overwrite"
            ).parquet(path)
            saved = spark.read.parquet(path).agg(
                F.count("prediction").alias("rows"), F.sum("squared_distance").alias("cost")
            ).first()
            if saved.rows != profile["rows"] or not math.isclose(
                saved.cost, model["final_WCSS"], rel_tol=config["wcss_relative_tolerance"]
            ):
                raise RuntimeError("saved predictions do not match the full-run model")
            print(f"Saved {saved.rows:,} assignments; WCSS={saved.cost:.3f}")
            return

        profile["control_sha256"] = write_control(out / "control.csv", config["data_seed"])
        save_json(out / "data_profile.json", profile)
        save_json(out / "environment.json", {
            "spark": spark.version, "python": sys.version.split()[0], "platform": platform.platform(),
            "java": spark._jvm.java.lang.System.getProperty("java.version"),
            "master": spark.sparkContext.master, "driver_memory": config["driver_memory"],
            "partitions": profile["partitions"], "shared_preparation_seconds": preparation,
            "memory_meter": "process tree RSS sampled at 0.1 s during fit and scoring",
        })
        k = study(working, evaluation, config, out)
        print(f"Selected k={k}", flush=True)
        benchmark(working, evaluation, profile, config, k, preparation, out)
        print(f"Results saved to {out.relative_to(ROOT)}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
