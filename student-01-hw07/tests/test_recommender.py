import pandas as pd
import pytest
from pyspark.sql import functions as F

from src.common import load_config, start_spark
from src.evaluate import rating_metrics, summarize, user_metrics
from src.prepare import check_split, split_by_time
from src.recommend import add_fallback, als_top, popular_movies, popular_top, rank_candidates
from src.train_als import choose_best, train_model


LIST_SCHEMA = "userId int, movieId int, rank int, score float"
RATING_SCHEMA = "userId int, movieId int, rating double"


@pytest.fixture(scope="session")
def config():
    config = load_config()
    config.update(cores=2, partitions=2, driver_memory="1g", candidates=30, min_ratings=2)
    return config


@pytest.fixture(scope="session")
def spark(config):
    session = start_spark(config)
    yield session
    session.stop()


@pytest.fixture(scope="session")
def train(spark):
    # 20 users and 40 movies. Every user rated about a third of the movies.
    rows = [
        (user, movie, float(1 + (user * movie) % 5))
        for user in range(1, 21) for movie in range(1, 41) if (user + movie) % 3 == 0
    ]
    return spark.createDataFrame(rows, RATING_SCHEMA).cache()


@pytest.fixture(scope="session")
def model(train, config):
    return train_model(train, 4, 0.1, 3, config)


def as_rows(lists):
    return [tuple(row) for row in lists.orderBy("userId", "rank").collect()]


# Split

def test_split_borders_and_short_histories(spark, config):
    rows = [(n, movie, 4.0, 1000 + movie) for n in (1, 2, 3, 20, 90) for movie in range(1, n + 1)]
    ratings = spark.createDataFrame(rows, "userId int, movieId int, rating double, timestamp long")
    split = split_by_time(ratings, config)
    sizes = {(row.userId, row.part): row["count"] for row in split.groupBy("userId", "part").count().collect()}
    assert sizes == {
        (1, "train"): 1,
        (2, "train"): 1, (2, "test"): 1,
        (3, "train"): 2, (3, "test"): 1,
        (20, "train"): 14, (20, "valid"): 3, (20, "test"): 3,
        (90, "train"): 63, (90, "valid"): 13, (90, "test"): 14,
    }
    parts = [split.where(F.col("part") == name) for name in ("train", "valid", "test")]
    assert check_split(len(rows), *parts)["rows_after"] == len(rows)


def test_same_time_is_ordered_by_movie_id(spark, config):
    rows = [(1, movie, 4.0, 1000) for movie in (5, 3, 9, 1, 7, 2, 8, 4, 10, 6)]
    ratings = spark.createDataFrame(rows, "userId int, movieId int, rating double, timestamp long")
    split = split_by_time(ratings, config).orderBy("rn").collect()
    assert [row.movieId for row in split] == list(range(1, 11))
    assert [row.part for row in split] == ["train"] * 7 + ["valid"] + ["test"] * 2


def test_wrong_split_is_found(spark):
    schema = "userId int, movieId int, rating double, timestamp long"
    early = spark.createDataFrame([(1, 1, 4.0, 10)], schema)
    late = spark.createDataFrame([(1, 2, 4.0, 20)], schema)
    last = spark.createDataFrame([(1, 3, 4.0, 30)], schema)
    check_split(3, early, late, last)
    with pytest.raises(ValueError):
        check_split(3, late, early, last)
    with pytest.raises(ValueError):
        check_split(3, early, early, last)


# Top 10

def test_seen_movies_are_not_recommended(model, train, config):
    lists = als_top(model, train, config)
    assert lists.count() > 0
    assert lists.join(train, ["userId", "movieId"]).count() == 0


def test_rank_goes_from_1_to_10_without_repeats(model, train, config):
    users = als_top(model, train, config).groupBy("userId").agg(
        F.sort_array(F.collect_list("rank")).alias("ranks"),
        F.countDistinct("movieId").alias("movies"),
    ).collect()
    assert len(users) == 20
    for user in users:
        assert user.ranks == list(range(1, 11))
        assert user.movies == 10


def test_second_run_gives_the_same_order(model, train, config):
    again = train_model(train, 4, 0.1, 3, config)
    assert as_rows(als_top(model, train, config)) == as_rows(als_top(again, train, config))


def test_equal_scores_are_ordered_by_movie_id(spark, train):
    rows = [(99, movie, 5.0) for movie in (8, 2, 6, 4)] + [(99, 50, 9.0)]
    candidates = spark.createDataFrame(rows, "userId int, movieId int, score float")
    expected = [50, 2, 4, 6, 8]
    for shuffled in (candidates, candidates.orderBy(F.desc("movieId")).repartition(3)):
        lists = rank_candidates(shuffled, train, 10).orderBy("rank").collect()
        assert [row.movieId for row in lists] == expected


# Popularity and fallback

def test_popularity_order_and_minimum(spark):
    rows = [(user, 1, 3.0) for user in range(3)]
    rows += [(user, 2, 3.0) for user in range(2)]
    rows += [(user, 3, 4.0) for user in range(2)]
    rows += [(0, 4, 5.0)]
    ratings = spark.createDataFrame(rows, RATING_SCHEMA)
    movies = [row.movieId for row in popular_movies(ratings, 2).collect()]
    # Movie 3 has a better average than movie 2. Movie 4 has only one rating.
    assert movies == [1, 3, 2]


def test_unknown_user_gets_the_fallback_list(spark, model, train, config):
    users = spark.createDataFrame([(1,), (777,)], "userId int")
    popular = popular_movies(train, config["min_ratings"])
    als_lists = als_top(model, train, config)
    full = add_fallback(als_lists, popular_top(popular, train, users, 10), 10)

    assert als_lists.where("userId = 777").count() == 0
    new_user = full.where("userId = 777").orderBy("rank").collect()
    assert [row["rank"] for row in new_user] == list(range(1, 11))
    assert [row.movieId for row in new_user] == [row.movieId for row in popular.limit(10).collect()]


def test_short_als_list_is_filled(spark, train, config):
    users = spark.createDataFrame([(1,)], "userId int")
    popular = popular_top(popular_movies(train, config["min_ratings"]), train, users, 10)
    favourite = popular.where("rank = 2").first().movieId
    short = spark.createDataFrame([(1, 40, 1, 4.5), (1, favourite, 2, 4.0)], LIST_SCHEMA)
    full = add_fallback(short, popular, 10).orderBy("rank").collect()
    movies = [row.movieId for row in full]

    assert movies[:2] == [40, favourite]
    assert len(movies) == len(set(movies)) == 10
    seen = {row.movieId for row in train.where("userId = 1").collect()}
    assert not seen & set(movies)


# Metrics

def test_metrics_by_hand(spark, config):
    part = spark.createDataFrame(
        [(1, 10, 5.0), (1, 11, 4.0), (1, 12, 3.5), (2, 10, 2.0), (3, 10, 4.0)], RATING_SCHEMA
    )
    # User 1: hits at ranks 1 and 4 in a short list. User 2: nothing relevant. User 3: no list.
    lists = spark.createDataFrame(
        [(1, 10, 1, 5.0), (1, 12, 2, 4.0), (1, 30, 3, 3.0), (1, 11, 4, 2.0), (2, 10, 1, 5.0)],
        LIST_SCHEMA,
    )
    result = summarize(user_metrics(lists, part, config), 10)
    assert result["users"] == 3
    assert result["users_without_relevant"] == 1
    assert result["p10"] == pytest.approx((2 / 10 + 0 + 0) / 3)
    assert result["r10"] == pytest.approx((2 / 2 + 0) / 2)
    assert result["map10"] == pytest.approx(((1 / 1 + 2 / 4) / 2 + 0) / 2)
    assert result["user_coverage"] == pytest.approx(2 / 3)
    assert result["list_coverage"] == 0


def test_empty_group_has_no_metrics(spark, config):
    part = spark.createDataFrame([], RATING_SCHEMA)
    lists = spark.createDataFrame([], LIST_SCHEMA)
    result = summarize(user_metrics(lists, part, config), 10)
    assert result["users"] == 0
    assert result["p10"] is None
    assert result["list_coverage"] is None


def test_dropped_rows_are_counted(spark, model):
    part = spark.createDataFrame([(1, 1, 4.0), (1, 999, 4.0), (777, 1, 4.0)], RATING_SCHEMA)
    result = rating_metrics(model, part)
    assert result["rows"] == 3
    assert result["predicted_rows"] == 1
    assert result["dropped_share"] == pytest.approx(2 / 3)


# Choice of the configuration

def test_fast_run_wins_when_quality_is_close():
    table = pd.DataFrame({
        "name": ["best but slow", "close and fast", "bad"],
        "p10": [0.100, 0.099, 0.050],
        "list_coverage": [1.0, 1.0, 1.0],
        "fit_seconds": [300, 100, 10],
    })
    assert choose_best(table, 0.02)["name"] == "close and fast"
