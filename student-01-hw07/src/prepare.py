import platform

from pyspark.sql import Window, functions as F

from src.common import PARTS, RAW, RESULTS, load_config, read_part, save_json, start_spark


SCHEMA = "userId INT, movieId INT, rating DOUBLE, timestamp LONG"


def split_by_time(ratings, config):
    by_user = Window.partitionBy("userId")
    ordered = by_user.orderBy("timestamp", "movieId")
    n = F.col("n_user")
    return (
        ratings
        .withColumn("n_user", F.count("*").over(by_user))
        .withColumn("rn", F.row_number().over(ordered))
        # Borders are rounded down. At least one rating stays in train.
        # Whole percents are used because 0.7 * 90 gives 62.99 instead of 63.
        .withColumn("train_end", F.greatest(F.lit(1), F.floor(n * config["train_end_percent"] / 100)))
        .withColumn("valid_end", F.greatest("train_end", F.floor(n * config["valid_end_percent"] / 100)))
        .withColumn(
            "part",
            F.when(F.col("rn") <= F.col("train_end"), "train")
            .when(F.col("rn") <= F.col("valid_end"), "valid")
            .otherwise("test"),
        )
        .select("userId", "movieId", "rating", "timestamp", "rn", "part")
    )


def check_order(earlier, later):
    # A struct is compared by timestamp first and by movieId second.
    moment = F.struct("timestamp", "movieId")
    last = earlier.groupBy("userId").agg(F.max(moment).alias("last"))
    first = later.groupBy("userId").agg(F.min(moment).alias("first"))
    borders = last.join(first, "userId")
    return {
        "users_checked": borders.count(),
        "wrong_order": borders.where(F.col("last") >= F.col("first")).count(),
        "same_time_on_border": borders.where("last.timestamp = first.timestamp").count(),
    }


def check_split(rows_before, train, valid, test):
    key = ["userId", "movieId"]
    checks = {
        "rows_before": rows_before,
        "rows_after": train.count() + valid.count() + test.count(),
        "common_rows_train_valid": train.join(valid, key).count(),
        "common_rows_train_test": train.join(test, key).count(),
        "common_rows_valid_test": valid.join(test, key).count(),
        "order_train_valid": check_order(train, valid),
        "order_valid_test": check_order(valid, test),
        "order_train_test": check_order(train, test),
    }
    common = [value for name, value in checks.items() if name.startswith("common")]
    wrong = [value["wrong_order"] for name, value in checks.items() if name.startswith("order")]
    if checks["rows_before"] != checks["rows_after"] or sum(common) > 0 or sum(wrong) > 0:
        raise ValueError(f"The split is wrong: {checks}")
    return checks


def describe_part(part):
    return {
        "rows": part.count(),
        "users": part.select("userId").distinct().count(),
        "movies": part.select("movieId").distinct().count(),
    }


def cold_start(train, part):
    result = {}
    for column, name in [("userId", "users"), ("movieId", "movies")]:
        known = train.select(column).distinct()
        all_ids = part.select(column).distinct()
        total = all_ids.count()
        cold = all_ids.join(known, column, "left_anti").count()
        cold_rows = part.join(known, column, "left_anti").count()
        result[name] = {
            "total": total, "cold": cold, "cold_share": cold / total, "cold_rows": cold_rows,
        }
    return result


def main():
    config = load_config()
    spark = start_spark(config)
    RESULTS.mkdir(exist_ok=True)

    raw = spark.read.option("header", True).schema(SCHEMA).csv(str(RAW / "ratings.csv"))
    ratings = raw.dropDuplicates(["userId", "movieId", "timestamp"]).cache()
    raw_rows, rows_before = raw.count(), ratings.count()

    split = split_by_time(ratings, config)
    split.write.mode("overwrite").partitionBy("part").parquet(str(PARTS))

    train, valid, test = [read_part(spark, name).cache() for name in ("train", "valid", "test")]
    checks = check_split(rows_before, train, valid, test)
    users = ratings.select("userId").distinct()
    profile = {
        "duplicates_removed": raw_rows - rows_before,
        "parts": {
            "all": describe_part(ratings), "train": describe_part(train),
            "valid": describe_part(valid), "test": describe_part(test),
        },
        "users_without_valid": users.join(valid, "userId", "left_anti").count(),
        "users_without_test": users.join(test, "userId", "left_anti").count(),
        "cold_start": {"valid": cold_start(train, valid), "test": cold_start(train, test)},
        "checks": checks,
    }
    save_json(RESULTS / "split_profile.json", profile)

    # The shortest history is the easiest one to check by hand.
    user = ratings.groupBy("userId").count().orderBy("count", "userId").first().userId
    example = split.where(F.col("userId") == user).orderBy("rn").toPandas()
    example.to_csv(RESULTS / "split_example.csv", index=False)

    save_json(RESULTS / "environment.json", {
        "python": platform.python_version(),
        "spark": spark.version,
        "java": spark._jvm.java.lang.System.getProperty("java.version"),
        "system": platform.platform(),
        "master": spark.sparkContext.master,
        "driver_memory": config["driver_memory"],
        "shuffle_partitions": config["partitions"],
    })
    print(example.to_string(index=False))
    print("Parts:", profile["parts"])
    print("Cold start:", profile["cold_start"])
    print("All split checks passed:", checks)
    spark.stop()


if __name__ == "__main__":
    main()
