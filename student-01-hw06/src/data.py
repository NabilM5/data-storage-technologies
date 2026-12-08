from hashlib import sha256
from time import perf_counter

from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F


FEATURES = ["x1", "x2", "x3", "x4", "x5"]


def bucket(name, modulus):
    return F.pmod(F.xxhash64("id", F.lit(name)), F.lit(modulus))


def generate(spark, config):
    data = spark.range(config["rows"], numPartitions=config["partitions"])
    for name in FEATURES + ["noise"]:
        data = data.withColumn(name, bucket(name, 1_000_000) / 1_000_000.0)
    x1, x2, x3, x4, x5, noise = [F.col(name) for name in FEATURES + ["noise"]]
    score = 2 * x1 - 1.3 * x2 + F.sin(6 * x3) + 0.8 * x4 * x5 + 0.4 * (noise - 0.5)
    fold = bucket("split", 100)
    return (
        data.withColumn("label", (score > 0.7).cast("double"))
        .drop("noise")
        .withColumn("split", F.when(fold < 70, "train").when(fold < 85, "validation").otherwise("test"))
        .withColumn("batch", bucket(f"batch:{config['seed']}", config["sgd"]["batches"]))
    )


def split_data(frame):
    return {
        name: frame.where(F.col("split") == name).drop("split")
        for name in ("train", "validation", "test")
    }


def describe_test_ids(data):
    row = data.agg(
        F.count("*").alias("rows"),
        F.sum("id").alias("id_sum"),
        F.sum(F.xxhash64("id", F.lit("a")).cast("decimal(38,0)")).alias("hash_a"),
        F.sum(F.xxhash64("id", F.lit("b")).cast("decimal(38,0)")).alias("hash_b"),
    ).first()
    summary = f"{row.rows}:{row.id_sum}:{row.hash_a}:{row.hash_b}"
    return {
        "rows": row.rows,
        "id_sum": row.id_sum,
        "id_fingerprint": sha256(summary.encode("ascii")).hexdigest(),
    }


def prepare(spark, config):
    start = perf_counter()
    frame = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(
        generate(spark, config)
    )
    parts = {name: data.cache() for name, data in split_data(frame).items()}
    profile = {}
    for name, data in parts.items():
        row = data.agg(
            F.count("*").alias("rows"),
            F.sum("label").cast("long").alias("positives"),
            F.sum("id").alias("id_sum"),
        ).first()
        profile[name] = {
            "rows": row.rows,
            "positives": row.positives,
            "positive_share": row.positives / row.rows,
            "id_sum": row.id_sum,
            "partitions": data.rdd.getNumPartitions(),
        }
    n = config["rows"]
    if sum(part["rows"] for part in profile.values()) != n:
        raise RuntimeError("Split counts do not match the generated range")
    preparation_seconds = perf_counter() - start
    profile["test"]["id_fingerprint"] = describe_test_ids(parts["test"])["id_fingerprint"]
    return parts, {
        "schema_version": config["schema_version"],
        "schema": frame.schema.simpleString(),
        "generator": "Week 9 slide 6, Spark xxhash64 default seed 42",
        "seed": config["seed"],
        "rows": n,
        "features": FEATURES,
        "splits": profile,
        "preparation_seconds": preparation_seconds,
    }
