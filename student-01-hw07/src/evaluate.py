import pandas as pd
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Window, functions as F

from src.common import MODELS, RAW, RESULTS, load_config, load_json, read_part, save_json, start_spark


LISTS = {
    "ALS": "top10.parquet",
    "Popularity": "top10_popular.parquet",
    "ALS + fallback": "top10_with_fallback.parquet",
}


def rating_metrics(model, part):
    rows = part.count()
    # coldStartStrategy="drop" removes rows without a forecast, so count them too.
    error = F.col("rating") - F.col("prediction")
    row = model.transform(part).agg(
        F.count("*").alias("predicted"),
        F.sqrt(F.avg(error * error)).alias("rmse"),
        F.avg(F.abs(error)).alias("mae"),
    ).first()
    return {
        "rows": rows,
        "predicted_rows": row.predicted,
        "dropped_rows": rows - row.predicted,
        "dropped_share": (rows - row.predicted) / rows,
        "rmse": row.rmse,
        "mae": row.mae,
    }


def user_metrics(lists, part, config):
    """One row for every user of the part, even if the user has no list."""
    k = config["k"]
    users = part.select("userId").distinct()
    relevant = part.where(F.col("rating") >= config["relevant_rating"]).select("userId", "movieId")
    returned = lists.groupBy("userId").agg(F.count("*").alias("returned"))
    relevant_count = relevant.groupBy("userId").agg(F.count("*").alias("relevant"))

    by_rank = Window.partitionBy("userId").orderBy("rank")
    hits = (
        lists.join(relevant, ["userId", "movieId"])
        # The second hit at rank 5 gives precision 2 / 5.
        .withColumn("hit_number", F.row_number().over(by_rank))
        .groupBy("userId")
        .agg(
            F.count("*").alias("hits"),
            F.sum(F.col("hit_number") / F.col("rank")).alias("precision_sum"),
        )
    )
    has_relevant = F.col("relevant") > 0
    return (
        users.join(returned, "userId", "left")
        .join(relevant_count, "userId", "left")
        .join(hits, "userId", "left")
        .fillna(0)
        # Always divide by 10, also for a short list.
        .withColumn("precision", F.col("hits") / k)
        # Without relevant movies these are null, and avg() skips null.
        .withColumn("recall", F.when(has_relevant, F.col("hits") / F.col("relevant")))
        .withColumn("ap", F.when(has_relevant, F.col("precision_sum") / F.least("relevant", F.lit(k))))
    )


def summarize(per_user, k):
    row = per_user.agg(
        F.count("*").alias("users"),
        F.count("recall").alias("users_with_relevant"),
        F.avg("precision").alias("p10"),
        F.avg("recall").alias("r10"),
        F.avg("ap").alias("map10"),
        F.count(F.when(F.col("returned") > 0, 1)).alias("users_with_list"),
        F.count(F.when(F.col("returned") == k, 1)).alias("users_with_full_list"),
    ).first().asDict()
    users = row["users"]
    row["users_without_relevant"] = users - row["users_with_relevant"]
    # An empty group has no metrics.
    row["user_coverage"] = row["users_with_list"] / users if users else None
    row["list_coverage"] = row["users_with_full_list"] / users if users else None
    return row


def add_group(per_user, train, config):
    history = train.groupBy("userId").agg(F.count("*").alias("history"))
    return (
        per_user.join(history, "userId", "left")
        .fillna(0, subset=["history"])
        .withColumn(
            "group",
            F.when(F.col("history") == 0, "cold")
            .when(F.col("history") < config["rare_history"], "rare")
            .otherwise("enough"),
        )
    )


def main():
    config = load_config()
    k = config["k"]
    best = load_json(RESULTS / "best_config.json")
    seconds = load_json(RESULTS / "top10_seconds.json")
    spark = start_spark(config)
    train = read_part(spark, "train").cache()
    valid = read_part(spark, "valid")
    test = read_part(spark, "test").cache()
    test_users = test.select("userId").distinct().cache()
    catalog = spark.read.option("header", True).csv(str(RAW / "movies.csv")).count()
    movie_ratings = train.groupBy("movieId").agg(F.count("*").alias("ratings")).cache()

    model = ALSModel.load(str(MODELS / best["name"]))
    metrics = {"config": best, "rating": rating_metrics(model, test), "methods": {}, "groups": {}}
    coverage = {}
    comparison, groups = [], []

    for method, file in LISTS.items():
        lists = spark.read.parquet(str(RESULTS / file)).join(test_users, "userId").cache()
        seen = lists.join(train, ["userId", "movieId"]).count()
        if seen > 0:
            raise ValueError(f"{method}: {seen} seen movies in the lists")

        per_user = add_group(user_metrics(lists, test, config), train, config).cache()
        total = summarize(per_user, k)
        shown = lists.select("movieId").distinct().count()
        # How well known are the movies in the lists?
        known = lists.join(movie_ratings, "movieId").agg(
            F.median("ratings").alias("median"),
            F.avg((F.col("ratings") < config["min_ratings"]).cast("int")).alias("rare_share"),
        ).first()

        metrics["methods"][method] = {
            "p10": total["p10"], "r10": total["r10"], "map10": total["map10"],
            "median_ratings_of_shown_movie": known["median"],
            "share_of_movies_below_min_ratings": known.rare_share,
            "share_of_movies_from_valid": lists.join(valid, ["userId", "movieId"]).count() / lists.count(),
        }
        coverage[method] = {
            "test_users": total["users"],
            "users_without_relevant": total["users_without_relevant"],
            "users_with_list": total["users_with_list"],
            "users_with_full_list": total["users_with_full_list"],
            "users_with_short_list": total["users_with_list"] - total["users_with_full_list"],
            "users_without_list": total["users"] - total["users_with_list"],
            "movies_shown": shown,
            "movies_in_catalog": catalog,
            "user_coverage": total["user_coverage"],
            "list_coverage": total["list_coverage"],
            "catalog_coverage": shown / catalog,
            "seen_movies_in_lists": seen,
        }
        comparison.append({
            "method": method, "P@10": total["p10"], "R@10": total["r10"], "MAP@10": total["map10"],
            "user_coverage": total["user_coverage"], "list_coverage": total["list_coverage"],
            "catalog_coverage": shown / catalog, "top10_seconds": seconds[method],
        })

        metrics["groups"][method] = {}
        for name in ("enough", "rare", "cold"):
            group = summarize(per_user.where(F.col("group") == name), k)
            metrics["groups"][method][name] = group
            groups.append({
                "group": name, "method": method, "users": group["users"],
                "users_with_relevant": group["users_with_relevant"],
                "P@10": group["p10"], "R@10": group["r10"], "MAP@10": group["map10"],
                "list_coverage": group["list_coverage"],
            })
        lists.unpersist()
        per_user.unpersist()

    save_json(RESULTS / "metrics.json", metrics)
    save_json(RESULTS / "coverage.json", coverage)
    comparison = pd.DataFrame(comparison)
    groups = pd.DataFrame(groups).sort_values(["group", "method"])
    comparison.to_csv(RESULTS / "comparison.csv", index=False)
    groups.to_csv(RESULTS / "groups.csv", index=False, na_rep="n/a")

    print("Rating error on test:", metrics["rating"])
    print(comparison.round(5).to_string(index=False))
    print(groups.round(5).to_string(index=False, na_rep="n/a"))
    spark.stop()


if __name__ == "__main__":
    main()
