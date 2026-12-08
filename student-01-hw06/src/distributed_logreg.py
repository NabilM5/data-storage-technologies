from itertools import islice
from time import perf_counter

import numpy as np
from pyspark import StorageLevel
from pyspark.sql import functions as F

from src.data import FEATURES
from src.evaluate import quality


def initial_parameters(dimensions, seed):
    weights = np.random.default_rng(seed).normal(0.0, 0.01, dimensions)
    return np.append(weights, 0.0)


def sigmoid(logits):
    magnitude = np.exp(-np.abs(logits))
    return np.where(logits >= 0, 1 / (1 + magnitude), magnitude / (1 + magnitude))


def gradient(features, labels, params):
    logits = features @ params[:-1] + params[-1]
    errors = sigmoid(logits) - labels
    total = np.append(features.T @ errors, errors.sum())
    signed_margin = (1 - 2 * labels) * logits
    loss = np.logaddexp(0, signed_margin).sum()
    return total, float(loss), len(labels)


def objective(features, labels, params, l2):
    _, loss, count = gradient(features, labels, params)
    return loss / count + penalty(params, l2)


def penalty(params, l2):
    return float(0.5 * l2 * (params[:-1] @ params[:-1]))


def merge(left, right):
    return left[0] + right[0], left[1] + right[1], left[2] + right[2]


def row_blocks(rows):
    while chunk := list(islice(rows, 8192)):
        data = np.asarray(chunk, dtype=np.float64)
        yield data[:, :-2], data[:, -2], data[:, -1]


def make_blocks(train):
    return train.select(*FEATURES, "label", "batch").rdd.mapPartitions(row_blocks).persist(
        StorageLevel.MEMORY_AND_DISK
    )


def partition_gradient(blocks, params, batch):
    total = (np.zeros_like(params), 0.0, 0)
    for features, labels, batches in blocks:
        keep = batches == batch
        total = merge(total, gradient(features[keep], labels[keep], params))
    yield total


def aggregate_gradient(blocks, params, batch):
    shared = blocks.context.broadcast(params)
    try:
        return blocks.mapPartitions(
            lambda rows: partition_gradient(rows, shared.value, batch)
        ).treeReduce(merge)
    finally:
        shared.destroy()


def step(params, partial, rate, l2):
    total, loss, count = partial
    if count == 0:
        raise ValueError("Empty SGD mini-batch")
    if not np.isfinite(total).all() or not np.isfinite(loss):
        raise FloatingPointError("Non-finite gradient or loss")
    update = total / count
    # The bias is the last component and has no L2 penalty.
    update[:-1] += l2 * params[:-1]
    result = params - rate * update
    if not np.isfinite(result).all():
        raise FloatingPointError("Non-finite model parameters")
    return result


def predict(frame, params):
    logit = sum(F.col(name) * float(weight) for name, weight in zip(FEATURES, params[:-1]))
    logit = logit + float(params[-1])
    magnitude = F.exp(-F.abs(logit))
    probability = F.when(logit >= 0, 1 / (1 + magnitude)).otherwise(magnitude / (1 + magnitude))
    return frame.select("label", probability.alias("score"))


def fit(blocks, monitor, config, params):
    settings = config["sgd"]
    weights = initial_parameters(len(FEATURES), config["seed"])
    history = []
    best_loss = float("inf")
    patience_loss = best_loss
    best_weights = weights
    best_iteration = stale = 0
    reason = "max_iter"
    for iteration in range(1, settings["max_iter"] + 1):
        start = perf_counter()
        batch = (iteration - 1) % settings["batches"]
        partial = aggregate_gradient(blocks, weights, batch)
        train_loss = partial[1] / partial[2] + penalty(weights, params["l2"]) if partial[2] else None
        try:
            weights = step(weights, partial, params["rate"], params["l2"])
        except FloatingPointError as error:
            raise FloatingPointError(f"SGD iteration {iteration}, {params}: {error}") from error
        metrics = quality(predict(monitor, weights), config)
        loss = metrics["log_loss"]
        history.append({
            "iteration": iteration, "train_loss": train_loss, "validation_loss": loss,
            "PR-AUC": metrics["pr_auc"], "elapsed_seconds": perf_counter() - start,
            "batch": batch, "batch_rows": partial[2],
        })
        if loss < best_loss:
            best_loss, best_weights, best_iteration = loss, weights, iteration
        if loss < patience_loss - settings["min_delta"]:
            patience_loss, stale = loss, 0
        else:
            stale += 1
            if stale >= settings["patience"]:
                reason = "validation_patience"
                break
    return best_weights, history, best_iteration, reason
