from time import perf_counter

import pandas as pd
from pyspark.ml.recommendation import ALS

from src.common import MODELS, RESULTS, load_config, read_part, save_json, start_spark
from src.evaluate import rating_metrics, summarize, user_metrics
from src.recommend import als_top


def train_model(train, rank, reg, iterations, config):
    als = ALS(
        userCol="userId", itemCol="movieId", ratingCol="rating",
        rank=rank, regParam=reg, maxIter=iterations, **config["als"],
    )
    return als.fit(train)


def run(train, valid, rank, reg, iterations, config):
    name = f"rank{rank}_reg{reg}_iter{iterations}"
    print("Start", name, flush=True)

    start = perf_counter()
    model = train_model(train, rank, reg, iterations, config)
    user_factors = model.userFactors.count()
    movie_factors = model.itemFactors.count()
    fit_seconds = perf_counter() - start

    start = perf_counter()
    rating = rating_metrics(model, valid)
    transform_seconds = perf_counter() - start

    start = perf_counter()
    lists = als_top(model, train, config).cache()
    lists.count()
    top10_seconds = perf_counter() - start

    quality = summarize(user_metrics(lists, valid, config), config["k"])
    lists.unpersist()
    model.write().overwrite().save(str(MODELS / name))
    return {
        "name": name, "rank": rank, "regParam": reg, "maxIter": iterations,
        "seed": config["als"]["seed"], "implicitPrefs": config["als"]["implicitPrefs"],
        "fit_seconds": fit_seconds,
        "transform_seconds": transform_seconds,
        "top10_seconds": top10_seconds,
        "rmse": rating["rmse"],
        "dropped_share": rating["dropped_share"],
        "p10": quality["p10"], "r10": quality["r10"], "map10": quality["map10"],
        "valid_users": quality["users"],
        "users_with_relevant": quality["users_with_relevant"],
        "user_coverage": quality["user_coverage"],
        "list_coverage": quality["list_coverage"],
        # One factor is rank numbers of 4 bytes (float32).
        "user_factors": user_factors,
        "movie_factors": movie_factors,
        "user_factors_mb": user_factors * rank * 4 / 1e6,
        "movie_factors_mb": movie_factors * rank * 4 / 1e6,
        "status": "ok",
    }


def choose_best(table, tolerance):
    good = table[table["p10"] >= table["p10"].max() * (1 - tolerance)]
    good = good[good["list_coverage"] >= good["list_coverage"].max() * (1 - tolerance)]
    return good.sort_values("fit_seconds").iloc[0]


def main():
    config = load_config()
    spark = start_spark(config)
    # The test part is not read in this file.
    train = read_part(spark, "train").select("userId", "movieId", "rating").cache()
    valid = read_part(spark, "valid").select("userId", "movieId", "rating").cache()
    train.count()
    valid.count()

    rows = []

    def run_and_save(rank, reg, iterations):
        rows.append(run(train, valid, rank, reg, iterations, config))
        # Save after every run, so a crash does not lose finished runs.
        pd.DataFrame(rows).to_csv(RESULTS / "raw_measurements.csv", index=False)
        print(rows[-1], flush=True)

    for rank in config["ranks"]:
        for reg in config["reg_params"]:
            run_and_save(rank, reg, config["first_max_iter"])

    first_step = pd.DataFrame(rows).sort_values("p10", ascending=False)
    for pair in first_step.head(config["second_step_pairs"]).itertuples():
        run_and_save(pair.rank, pair.regParam, config["second_max_iter"])

    table = pd.DataFrame(rows)
    best = choose_best(table, config["choice_tolerance"])
    save_json(RESULTS / "best_config.json", {
        "name": best["name"],
        "rank": int(best["rank"]),
        "regParam": float(best["regParam"]),
        "maxIter": int(best["maxIter"]),
        "seed": config["als"]["seed"],
        "valid_p10": float(best["p10"]),
        "valid_rmse": float(best["rmse"]),
        "fit_seconds": float(best["fit_seconds"]),
    })
    print(table.round(5).to_string(index=False))
    print("Best:", best["name"])
    spark.stop()


if __name__ == "__main__":
    main()
