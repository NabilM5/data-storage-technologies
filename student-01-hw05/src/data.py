import argparse
import csv
import hashlib
import json
import math
import random
from time import perf_counter

from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F

from src.settings import ROOT, load_config, start_spark


FEATURE_NAMES = tuple(load_config()["features"])


def uniform(seed, index):
    modulus = 1_000_003
    bucket = F.pmod(F.xxhash64("id", F.lit(seed), F.lit(index)), F.lit(modulus))
    return (bucket + 0.5) / modulus


def generate(spark, start, n, config):
    base = spark.range(start, start + n, numPartitions=config["partitions"])
    group = F.pmod(F.col("id"), F.lit(4))
    activity = F.when(group < 2, -1).otherwise(1)
    preference = F.when(F.pmod(group, F.lit(2)) == 0, -1).otherwise(1)
    columns = []
    for index, (name, spec) in enumerate(config["features"].items()):
        u = uniform(config["data_seed"], 2 * index)
        v = uniform(config["data_seed"], 2 * index + 1)
        noise = F.sqrt(-2 * F.log(u)) * F.cos(math.tau * v)
        value = (
            spec["base"] + spec["activity"] * activity
            + spec["preference"] * preference + spec["noise"] * noise
        )
        if name == "minutes":
            value = F.when(F.col("id") % 25_001 == 0, 200.0).otherwise(value)
        columns.append(value.cast("double").alias(name))
    return base.select("id", *columns)


def valid_rows(frame):
    values = F.array(*FEATURE_NAMES)
    return frame.where(~F.exists(
        values, lambda x: x.isNull() | F.isnan(x) | (F.abs(x) == float("inf"))
    ))


def clip_rows(frame, bounds):
    return frame.select("id", *[
        F.greatest(F.lit(low), F.least(F.col(name), F.lit(high))).alias(name)
        for name, (low, high) in zip(FEATURE_NAMES, bounds)
    ])


def clean_data(frame, bounds):
    return clip_rows(valid_rows(frame), bounds)


def summarize(frame):
    expressions = [F.count("*").alias("rows")]
    for name in FEATURE_NAMES:
        for label, function in (
            ("mean", F.avg), ("std", F.stddev_pop), ("min", F.min), ("max", F.max)
        ):
            expressions.append(function(name).alias(f"{name}_{label}"))
    summary = frame.agg(*expressions).first().asDict()
    return summary["rows"], {
        name: {field: summary[f"{name}_{field}"] for field in ("mean", "std", "min", "max")}
        for name in FEATURE_NAMES
    }


def scale(frame, statistics):
    return frame.select("id", *[
        ((F.col(name) - statistics[name]["mean"]) / (statistics[name]["std"] or 1.0))
        .alias(name)
        for name in FEATURE_NAMES
    ])


def with_vectors(frame):
    points = frame.select("id", F.array(*FEATURE_NAMES).alias("values"))
    return points.withColumn("features", array_to_vector("values"))


def prepare(spark, config):
    start = perf_counter()
    n = config["train_rows"]
    bounds = [spec["bounds"] for spec in config["features"].values()]
    raw = valid_rows(generate(spark, 0, n, config)).cache()
    clipped_counts = raw.agg(*[
        F.count(F.when((F.col(name) < low) | (F.col(name) > high), 1)).alias(name)
        for name, (low, high) in zip(FEATURE_NAMES, bounds)
    ]).first().asDict()
    train = clip_rows(raw, bounds).cache()
    count, stats = summarize(train)
    if not count:
        raise ValueError("empty training data after cleaning")

    scaled = scale(train, stats).cache()
    _, scaled_stats = summarize(scaled)
    working = with_vectors(scaled).cache()
    working.count()
    scaled.unpersist()
    train.unpersist()
    raw.unpersist()

    holdout = generate(spark, n, config["evaluation_pool_rows"], config)
    # The fixed seed permutes the holdout IDs independently of the working rows.
    holdout = holdout.orderBy(F.xxhash64("id", F.lit(config["sample_seed"])), "id").limit(
        config["evaluation_rows"]
    )
    evaluation = with_vectors(scale(clean_data(holdout, bounds), stats)).cache()
    eval_count = evaluation.count()
    profile = {
        "generated_training_rows": n,
        "rows": count,
        "rejected_rows": n - count,
        "evaluation_rows": eval_count,
        "dimensions": len(FEATURE_NAMES),
        "partitions": working.rdd.getNumPartitions(),
        "data_seed": config["data_seed"],
        "sample_seed": config["sample_seed"],
        "data_config_sha256": hashlib.sha256(
            json.dumps(config["features"], sort_keys=True).encode()
        ).hexdigest(),
        "scaler_fit": "working rows only, population standard deviation",
        "feature_statistics_after_clipping": stats,
        "scaled_feature_statistics": scaled_stats,
        "clipped_values": clipped_counts,
    }
    return working, evaluation, profile, perf_counter() - start


def write_control(path, seed):
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["id", *FEATURE_NAMES])
        for i in range(64):
            center = 20 * (i % 2)
            writer.writerow([i, *[center + rng.randint(-2, 2) for _ in FEATURE_NAMES]])
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--control", action="store_true", help="generate just the small CSV")
    args = parser.parse_args()
    config = load_config()
    path = ROOT / "results/control.csv"
    print(f"Control SHA-256: {write_control(path, config['data_seed'])}")
    if args.control:
        return

    spark = start_spark(config["cores"], config["partitions"], config["driver_memory"])
    try:
        working, evaluation, profile, seconds = prepare(spark, config)
        working.drop("features").write.mode("overwrite").parquet(str(ROOT / "data/working.parquet"))
        evaluation.drop("features").write.mode("overwrite").parquet(str(ROOT / "data/evaluation.parquet"))
        profile["shared_preparation_seconds"] = seconds
        (ROOT / "data/data_profile.json").write_text(json.dumps(profile, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
