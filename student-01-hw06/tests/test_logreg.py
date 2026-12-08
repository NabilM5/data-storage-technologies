import numpy as np
import pytest
from pyspark.sql import functions as F

from src.data import describe_test_ids, generate, split_data
from src.distributed_logreg import (
    fit,
    gradient,
    initial_parameters,
    make_blocks,
    objective,
    predict,
    sigmoid,
    step,
)
from src.settings import load_config, start_spark
from src.evaluate import auc, quality


X = np.array([[0.3, -1.0], [1.2, 0.5], [-0.7, 0.9], [0.0, -0.4]])
Y = np.array([0.0, 1.0, 1.0, 0.0])
PARAMS = np.array([0.2, -0.3, 0.1])


@pytest.fixture(scope="session")
def spark():
    config = load_config()
    config.update(cores=2, partitions=4, driver_memory="1g")
    session = start_spark(config)
    yield session
    session.stop()


def test_sigmoid_extremes():
    with np.errstate(over="raise"):
        actual = sigmoid(np.array([-1000.0, 0.0, 1000.0]))
    np.testing.assert_array_equal(actual, [0.0, 0.5, 1.0])


def test_gradient_matches_finite_differences():
    l2 = 0.07
    total, _, count = gradient(X, Y, PARAMS)
    analytical = total / count
    analytical[:-1] += l2 * PARAMS[:-1]
    numerical = []
    for delta in 1e-5 * np.eye(len(PARAMS)):
        high = objective(X, Y, PARAMS + delta, l2)
        low = objective(X, Y, PARAMS - delta, l2)
        numerical.append((high - low) / 2e-5)
    np.testing.assert_allclose(analytical, numerical, atol=1e-9)


def test_one_update_reduces_loss():
    params = np.zeros(3)
    updated = step(params, gradient(X, Y, params), rate=0.5, l2=0.01)
    assert objective(X, Y, updated, 0.01) < objective(X, Y, params, 0.01)


def test_distributed_partials_match_batch(spark):
    from src.distributed_logreg import aggregate_gradient

    groups = [(X[:2], Y[:2], np.zeros(2)), (X[2:], Y[2:], np.zeros(2))]
    blocks = spark.sparkContext.parallelize(groups, 2)
    summed = aggregate_gradient(blocks, PARAMS, batch=0)
    expected = gradient(X, Y, PARAMS)
    np.testing.assert_allclose(summed[0], expected[0], atol=1e-12)
    assert summed[1] == pytest.approx(expected[1])
    assert summed[2] == expected[2]


def test_split_and_initialization_repeat(spark):
    config = load_config()
    config["rows"] = 1000
    first = generate(spark, config).select("id", "split", "batch")
    config["partitions"] = 3
    second = generate(spark, config).select("id", "split", "batch")
    assert first.exceptAll(second).count() == 0
    np.testing.assert_array_equal(initial_parameters(5, 42), initial_parameters(5, 42))
    assert not np.array_equal(initial_parameters(5, 42), initial_parameters(5, 43))


def test_splits_are_disjoint(spark):
    config = load_config()
    config["rows"] = 1000
    parts = split_data(generate(spark, config))
    ids = [frame.select("id") for frame in parts.values()]
    assert all(frame.count() > 0 for frame in ids)
    assert ids[0].union(ids[1]).union(ids[2]).agg(
        F.count("*"), F.countDistinct("id")
    ).first() == (1000, 1000)


def test_id_fingerprint_is_stable_and_distinguishes_equal_sums(spark):
    first = spark.createDataFrame([(1,), (4,)], ["id"])
    second = spark.createDataFrame([(2,), (3,)], ["id"])
    identity = describe_test_ids(first)
    other = describe_test_ids(second)
    assert identity == describe_test_ids(first.orderBy(F.desc("id")).repartition(3))
    assert identity["rows"] == other["rows"] == 2
    assert identity["id_sum"] == other["id_sum"] == 5
    assert identity["id_fingerprint"] != other["id_fingerprint"]


def test_nonfinite_update_has_diagnostic():
    with pytest.raises(FloatingPointError, match="Non-finite"):
        step(PARAMS, (np.full(3, np.inf), 1.0, 1), rate=0.5, l2=0.01)


def test_perfect_ranking_has_unit_auc():
    assert auc([(900, 2, 0), (100, 0, 3)], 2, 3) == (1.0, 1.0)


def test_binned_auc_against_exact_ranking(spark):
    scores = spark.createDataFrame(
        [(1.0, 0.9009), (0.0, 0.9001), (1.0, 0.7), (0.0, 0.2)], ["label", "score"]
    )
    result = quality(scores, {"auc_bins": 1000}, thresholds=[0.9005])

    # Exact order gives PR 1/2 + (1/2 + 2/3)/4 and ranks 3 of 4 pairs correctly.
    exact_pr = 19 / 24
    exact_roc = 3 / 4
    assert result["pr_auc"] == pytest.approx(exact_pr - 0.125)
    assert result["roc_auc"] == pytest.approx(exact_roc - 0.125)
    assert result["thresholds"][0]["precision"] == 1.0
    assert result["thresholds"][0]["recall"] == 0.5


@pytest.mark.parametrize(
    "max_iter, min_delta, expected_updates, reason",
    [(2, 0.0, 2, "max_iter"), (8, 1.0, 3, "validation_patience")],
)
def test_fit_stops_and_restores_best_checkpoint(
    spark, max_iter, min_delta, expected_updates, reason
):
    config = load_config()
    config.update(rows=1000, partitions=4)
    config["sgd"].update(max_iter=max_iter, min_delta=min_delta, patience=2)
    parts = split_data(generate(spark, config))
    blocks = make_blocks(parts["train"])
    try:
        weights, history, best, stop_reason = fit(
            blocks, parts["validation"], config, {"rate": 1.0, "l2": 0.001}
        )
    finally:
        blocks.unpersist(blocking=True)
    assert stop_reason == reason
    assert len(history) == expected_updates
    assert best == min(history, key=lambda row: row["validation_loss"])["iteration"]
    restored_loss = quality(predict(parts["validation"], weights), config)["log_loss"]
    assert restored_loss == pytest.approx(history[best - 1]["validation_loss"])
    assert all(row["batch_rows"] > 0 for row in history)
    assert np.isfinite(weights).all()
