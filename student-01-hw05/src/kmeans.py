from dataclasses import dataclass
from itertools import islice
from time import perf_counter

import numpy as np
from pyspark import StorageLevel
from pyspark.sql import functions as F


@dataclass
class Model:
    centers: list
    initial_centers: list
    history: list
    reason: str


def row_blocks(rows):
    # Bound the size of each temporary distance matrix.
    while batch := list(islice(rows, 4096)):
        ids = np.array([row.id for row in batch], dtype=np.int64)
        values = np.array([row.values for row in batch], dtype=np.float64)
        yield ids, values


def make_blocks(frame):
    return frame.select("id", "values").rdd.mapPartitions(row_blocks).persist(
        StorageLevel.MEMORY_AND_DISK
    )


def distances(points, centers):
    columns = []
    for center in centers:
        diff = points - center
        columns.append(np.einsum("ij,ij->i", diff, diff))
    return np.column_stack(columns)


def partition_stats(blocks, centers):
    k = len(centers)
    counts = np.zeros(k, dtype=np.int64)
    sums = np.zeros((k, len(centers[0])))
    costs = np.zeros(k)
    for _, values in blocks:
        squared = distances(values, centers)
        labels = squared.argmin(axis=1)
        counts += np.bincount(labels, minlength=k)
        costs += np.bincount(labels, weights=squared.min(axis=1), minlength=k)
        for j in range(values.shape[1]):
            sums[:, j] += np.bincount(labels, weights=values[:, j], minlength=k)
    for cluster in range(k):
        yield cluster, (int(counts[cluster]), sums[cluster], float(costs[cluster]))


def merge_stats(left, right):
    return left[0] + right[0], left[1] + right[1], left[2] + right[2]


def seed_partition(partition, blocks, seed, round_number, count, centers, used_ids):
    rng = np.random.default_rng([seed, round_number, partition])
    candidates = []
    for ids, values in blocks:
        scores = rng.random(len(ids))
        if centers:
            # The smallest exponential time wins with probability D² / sum(D²).
            weights = distances(values, centers).min(axis=1)
            scores = np.full(len(ids), np.inf)
            np.divide(rng.exponential(size=len(ids)), weights, out=scores, where=weights > 0)
        available = np.flatnonzero(~np.isin(ids, used_ids))
        if len(available):
            best = available[np.lexsort((ids[available], scores[available]))[:count]]
            candidates.extend((float(scores[i]), int(ids[i]), values[i].tolist()) for i in best)
            candidates = sorted(candidates)[:count]
    if candidates:
        yield 0, candidates


def select_centers(blocks, count, seed, round_number, centers, used_ids):
    broadcast = blocks.context.broadcast(centers)
    try:
        candidates = blocks.mapPartitionsWithIndex(
            lambda i, rows: seed_partition(
                i, rows, seed, round_number, count, broadcast.value, used_ids
            )
        )
        return candidates.reduceByKey(
            lambda a, b: sorted(a + b)[:count], numPartitions=1
        ).values().first()
    finally:
        broadcast.destroy()


def initialize(blocks, k, seed, init):
    if init == "random":
        return [point for _, _, point in select_centers(blocks, k, seed, 0, [], [])]
    if init != "plus_plus":
        raise ValueError("init must be random or plus_plus")

    centers = []
    used_ids = []
    for step in range(k):
        [(_, point_id, point)] = select_centers(blocks, 1, seed, step, centers, used_ids)
        centers.append(point)
        used_ids.append(point_id)
    return centers


def distributed_stats(blocks, centers):
    broadcast = blocks.context.broadcast(centers)
    try:
        return dict(
            blocks.mapPartitions(lambda rows: partition_stats(rows, broadcast.value))
            .reduceByKey(merge_stats, numPartitions=min(len(centers), blocks.getNumPartitions()))
            .collect()
        )
    finally:
        broadcast.destroy()


def fit(blocks, n, k, seed, init="plus_plus", max_iter=30, tol=1e-4,
        wcss_tol=1e-9, initial_centers=None):
    if n == 0:
        raise ValueError("empty input")
    if not 1 <= k <= n or max_iter < 1 or tol < 0 or wcss_tol < 0:
        raise ValueError("invalid k, iteration limit or tolerance")
    if initial_centers is None:
        initial_centers = initialize(blocks, k, seed, init)
    centers = np.array(initial_centers, dtype=float)
    if centers.ndim != 2 or centers.shape[0] != k or not np.isfinite(centers).all():
        raise ValueError("invalid initial centers")
    history = []
    previous_cost = np.inf
    reason = "max_iter"

    for iteration in range(1, max_iter + 1):
        start = perf_counter()
        stats = distributed_stats(blocks, centers.tolist())
        count = sum(part[0] for part in stats.values())
        cost = sum(part[2] for part in stats.values())
        if count != n:
            raise RuntimeError(f"assigned {count} of {n} points")
        if cost > previous_cost + wcss_tol * max(1.0, previous_cost):
            raise RuntimeError(f"WCSS increased at iteration {iteration}")

        updated = centers.copy()
        for cluster, (assigned, vector_sum, _) in stats.items():
            if assigned:
                updated[cluster] = vector_sum / assigned
        if not np.isfinite(updated).all() or not np.isfinite(cost):
            raise RuntimeError("non-finite center or WCSS")
        shift = float(np.linalg.norm(updated - centers, axis=1).max())
        # This WCSS uses the centers before the update.
        history.append({
            "iteration": iteration,
            "WCSS": cost,
            "center_shift": shift,
            "elapsed_seconds": perf_counter() - start,
            "assigned_count": count,
            "empty_clusters": sum(part[0] == 0 for part in stats.values()),
        })
        centers = updated
        previous_cost = cost
        if shift <= tol:
            reason = "tolerance"
            break
    return Model(centers.tolist(), initial_centers, history, reason)


def squared_distance(values, center):
    terms = F.zip_with(values, center, lambda a, b: (a - b) * (a - b))
    return F.aggregate(terms, F.lit(0.0), lambda total, term: total + term)


def predict(frame, centers):
    squared = [
        squared_distance(F.col("values"), F.array(*[F.lit(x) for x in center]))
        for center in centers
    ]
    return (
        frame.withColumn("_distances", F.array(*squared))
        .withColumn("squared_distance", F.array_min("_distances"))
        .withColumn(
            "prediction",
            (F.array_position("_distances", F.col("squared_distance")) - 1).cast("int"),
        )
        .drop("_distances")
    )
