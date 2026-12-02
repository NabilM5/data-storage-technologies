import csv
import math

import numpy as np
import pytest
from pyspark.sql import functions as F

from src.data import FEATURE_NAMES, clean_data, write_control
from src.kmeans import fit, make_blocks, merge_stats, partition_stats, predict, seed_partition
from src.settings import start_spark


@pytest.fixture(scope="session")
def spark():
    session = start_spark(2, 3, "1g")
    yield session
    session.stop()


@pytest.fixture
def train(spark):
    def run(points, k, **options):
        rows = [(i, list(point)) for i, point in enumerate(points)]
        frame = (
            spark.createDataFrame(rows, "id long, values array<double>")
            .repartition(3).sortWithinPartitions("id")
        )
        blocks = make_blocks(frame)
        try:
            return fit(blocks, len(rows), k=k, seed=22, **options)
        finally:
            blocks.unpersist(blocking=True)
    return run


def test_one_cluster(train):
    model = train([(0., 2.), (2., 4.), (4., 6.)], 1)
    np.testing.assert_allclose(model.centers, [[2., 4.]])
    assert model.history[-1]["WCSS"] == pytest.approx(16.0)
    assert all(row["assigned_count"] == 3 for row in model.history)


def test_two_separated_clusters(train):
    model = train([(0., 0.), (0., 2.), (20., 20.), (20., 22.)], 2)
    np.testing.assert_allclose(sorted(model.centers), [[0., 1.], [20., 21.]])
    assert model.history[-1]["WCSS"] == pytest.approx(4.0)


def test_identical_points(train):
    model = train([(3., -1.)] * 6, 3)
    np.testing.assert_allclose(model.centers, [[3., -1.]] * 3)
    assert model.history[-1]["WCSS"] == 0


def test_empty_input(train):
    with pytest.raises(ValueError, match="empty"):
        train([], 2)


def test_empty_cluster(train):
    model = train([(0.,), (2.,)], 2, initial_centers=[[0.], [99.]])
    assert model.centers == [[1.], [99.]]
    assert model.history[-1]["empty_clusters"] == 1
    assert model.reason == "tolerance"


@pytest.mark.parametrize("bad_value", [None, math.nan, math.inf, -math.inf])
def test_invalid_values(spark, bad_value):
    schema = "id long, " + ", ".join(f"{name} double" for name in FEATURE_NAMES)
    frame = spark.createDataFrame(
        [(1, bad_value, *([100.] * 7)), (2, *([100.] * 8))], schema
    )
    cleaned = clean_data(frame, [[0, 200]] * 8)
    assert cleaned.count() == 1
    assert cleaned.where(F.col("id") == 2).count() == 1


def test_clipping(spark):
    schema = "id long, " + ", ".join(f"{name} double" for name in FEATURE_NAMES)
    frame = spark.createDataFrame([(1, -2., 300., *([100.] * 6))], schema)
    assert tuple(clean_data(frame, [[0, 200]] * 8).first())[1:] == (
        0., 200., 100., 100., 100., 100., 100., 100.
    )


def local_lloyd(points, centers):
    centers = [list(center) for center in centers]
    for _ in range(30):
        groups = [[] for _ in centers]
        for point in points:
            cluster = min(range(len(centers)), key=lambda c: math.dist(point, centers[c]))
            groups[cluster].append(point)
        updated = [
            [sum(column) / len(group) for column in zip(*group)] if group else center
            for group, center in zip(groups, centers)
        ]
        if updated == centers:
            break
        centers = updated
    labels = [
        min(range(len(centers)), key=lambda c: math.dist(point, centers[c]))
        for point in points
    ]
    cost = sum(math.dist(point, centers[label]) ** 2 for point, label in zip(points, labels))
    return centers, labels, cost


def test_local_matches_distributed(spark, train, tmp_path):
    path = tmp_path / "control.csv"
    write_control(path, 42)
    with path.open() as handle:
        reader = csv.reader(handle)
        next(reader)
        points = [tuple(map(float, row[1:])) for row in reader]

    start = [points[0], points[1]]
    centers, labels, cost = local_lloyd(points, start)
    model = train(points, 2, initial_centers=start)
    np.testing.assert_allclose(model.centers, centers, atol=1e-10)
    assert model.history[-1]["WCSS"] == pytest.approx(cost)
    counts = spark.createDataFrame(
        [(i, list(point), label) for i, (point, label) in enumerate(zip(points, labels))],
        "id long, values array<double>, expected int",
    )
    assert predict(counts, model.centers).where("prediction != expected").count() == 0


@pytest.mark.parametrize("init", ["random", "plus_plus"])
def test_fixed_seed(train, init):
    points = [(float(i), float(i % 3)) for i in range(30)]
    first = train(points, 3, init=init)
    second = train(points, 3, init=init)
    assert first.initial_centers == second.initial_centers
    np.testing.assert_allclose(first.centers, second.centers, atol=1e-10)
    assert [row["WCSS"] for row in first.history] == pytest.approx(
        [row["WCSS"] for row in second.history]
    )


def test_partial_statistics():
    chunks = [(np.array([0, 1, 2]), np.array([[0., 1.], [2., 1.], [9., 7.]]))]
    stats = dict(partition_stats(iter(chunks), [[1., 1.], [9., 8.]]))
    assert stats[0][0] == 2
    np.testing.assert_allclose(stats[0][1], [2., 2.])
    assert stats[0][2] == pytest.approx(2.0)
    assert stats[1][0] == 1
    np.testing.assert_allclose(stats[1][1], [9., 7.])
    assert stats[1][2] == pytest.approx(1.0)
    merged = merge_stats(stats[0], stats[0])
    assert merged[0] == 4 and merged[2] == 4.0
    np.testing.assert_allclose(merged[1], [4., 4.])


def test_weighted_seed_skips_zero_distance_points():
    blocks = [(np.array([0, 1]), np.array([[0.], [2.]]))]
    _, candidates = next(seed_partition(0, iter(blocks), 22, 1, 1, [[0.]], []))
    _, point_id, point = candidates[0]
    assert point_id == 1 and point == [2.]


def test_iteration_limit(train):
    model = train([(0.,), (4.,)], 1, initial_centers=[[0.]], max_iter=1)
    assert model.reason == "max_iter"
    assert model.centers == [[2.]]
    assert model.history[0]["WCSS"] == 16.0
