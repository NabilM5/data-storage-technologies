from time import perf_counter

import pandas as pd
from pyspark.ml.recommendation import ALSModel
from pyspark.sql import Window, functions as F

from src.common import MODELS, RAW, RESULTS, load_config, load_json, read_part, save_json, start_spark


def rank_candidates(candidates, train, k):
    seen = train.select("userId", "movieId")
    fresh = candidates.join(seen, ["userId", "movieId"], "left_anti")
    # movieId is the second key, so equal scores always get the same order.
    order = Window.partitionBy("userId").orderBy(F.desc("score"), "movieId")
    return (
        fresh.withColumn("rank", F.row_number().over(order))
        .where(F.col("rank") <= k)
        .select("userId", "movieId", "rank", "score")
    )


def als_top(model, train, config):
    # Take more than 10 movies, because the seen ones are removed later.
    raw = model.recommendForAllUsers(config["candidates"])
    candidates = (
        raw.select("userId", F.explode("recommendations").alias("rec"))
        .select("userId", "rec.movieId", F.col("rec.rating").alias("score"))
    )
    return rank_candidates(candidates, train, config["k"])


def popular_movies(train, min_ratings):
    return (
        train.groupBy("movieId")
        .agg(F.count("*").alias("ratings"), F.avg("rating").alias("avg_rating"))
        .where(F.col("ratings") >= min_ratings)
        .orderBy(F.desc("ratings"), F.desc("avg_rating"), "movieId")
    )


def popular_top(popular, train, users, k):
    movie_ids = [row.movieId for row in popular.collect()]
    all_popular = users.sparkSession.createDataFrame([(movie_ids,)], "popular array<int>")
    seen = train.groupBy("userId").agg(F.collect_set("movieId").alias("seen"))
    return (
        users.join(seen, "userId", "left")
        # A new user has no history, so nothing is removed.
        .withColumn("seen", F.coalesce("seen", F.array().cast("array<int>")))
        .crossJoin(F.broadcast(all_popular))
        .withColumn("movies", F.slice(F.array_except("popular", "seen"), 1, k))
        .select("userId", F.posexplode("movies").alias("position", "movieId"))
        .select(
            "userId", "movieId",
            (F.col("position") + 1).alias("rank"),
            F.lit(None).cast("float").alias("score"),
        )
    )


def add_fallback(als_lists, popular_lists, k):
    extra = popular_lists.join(als_lists, ["userId", "movieId"], "left_anti")
    both = als_lists.withColumn("source", F.lit(1)).unionByName(extra.withColumn("source", F.lit(2)))
    # ALS movies keep their order and popular movies go after them.
    order = Window.partitionBy("userId").orderBy("source", "rank")
    return (
        both.withColumn("rank", F.row_number().over(order))
        .where(F.col("rank") <= k)
        .select("userId", "movieId", "rank", "score")
    )


def save_lists(lists, name):
    start = perf_counter()
    lists.coalesce(4).write.mode("overwrite").parquet(str(RESULTS / name))
    return perf_counter() - start


def main():
    config = load_config()
    k = config["k"]
    best = load_json(RESULTS / "best_config.json")
    spark = start_spark(config)
    train = read_part(spark, "train").cache()
    train.count()
    model = ALSModel.load(str(MODELS / best["name"]))

    new_user = spark.createDataFrame([(config["new_user_id"],)], "userId int")
    users = train.select("userId").distinct().union(new_user)

    als_seconds = save_lists(als_top(model, train, config), "top10.parquet")

    start = perf_counter()
    popular = popular_movies(train, config["min_ratings"])
    popular_lists = popular_top(popular, train, users, k)
    save_lists(popular_lists, "top10_popular.parquet")
    popular_seconds = perf_counter() - start

    als_lists = spark.read.parquet(str(RESULTS / "top10.parquet"))
    popular_lists = spark.read.parquet(str(RESULTS / "top10_popular.parquet"))
    merge_seconds = save_lists(add_fallback(als_lists, popular_lists, k), "top10_with_fallback.parquet")
    full_lists = spark.read.parquet(str(RESULTS / "top10_with_fallback.parquet"))

    save_json(RESULTS / "top10_seconds.json", {
        "ALS": als_seconds,
        "Popularity": popular_seconds,
        "ALS + fallback": als_seconds + popular_seconds + merge_seconds,
    })

    # Small readable examples for the report.
    short_user = train.groupBy("userId").count().orderBy("count", "userId").first().userId
    cases = {"new user": config["new_user_id"], "short history": short_user, "usual history": 1}
    methods = {"ALS": als_lists, "Popularity": popular_lists, "ALS + fallback": full_lists}

    # Real ALS lists are full, so one list is cut by hand to show how it is filled.
    cut_list = als_lists.where((F.col("userId") == short_user) & (F.col("rank") <= 4))
    user_popular = popular_lists.where(F.col("userId") == short_user)
    filled_list = add_fallback(cut_list, user_popular, k)

    movies = spark.read.option("header", True).csv(str(RAW / "movies.csv"))
    movies = movies.select(F.col("movieId").cast("int"), "title")
    shown = [
        (case, method, lists.where(F.col("userId") == user))
        for case, user in cases.items() for method, lists in methods.items()
    ]
    shown.append(("cut to 4 by hand", "ALS + fallback", filled_list))
    tables = []
    for case, method, lists in shown:
        table = lists.join(movies, "movieId").orderBy("rank").toPandas()
        table["case"] = case
        table["method"] = method
        tables.append(table)
    examples = pd.concat(tables)[["case", "method", "userId", "rank", "movieId", "title", "score"]]
    examples.to_csv(RESULTS / "examples.csv", index=False)

    top20 = popular.limit(20).join(movies, "movieId").toPandas()
    top20 = top20.sort_values(["ratings", "avg_rating"], ascending=False)
    top20.to_csv(RESULTS / "popular_top20.csv", index=False)

    print(examples.to_string(index=False))
    print("Seconds:", load_json(RESULTS / "top10_seconds.json"))
    spark.stop()


if __name__ == "__main__":
    main()
