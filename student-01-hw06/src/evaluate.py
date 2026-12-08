import math
from time import perf_counter

from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F


def scored(model, frame):
    return model.transform(frame).select(
        "label", vector_to_array("probability")[1].alias("score")
    )


def auc(histogram, positive_count, negative_count):
    """Integrate PR and ROC curves by trapezoids over descending score buckets."""
    if not positive_count or not negative_count:
        raise ValueError("AUC needs both classes")
    tp = fp = pr_auc = roc_auc = recall = fpr = 0.0
    precision = 1.0
    for _, positives, negatives in sorted(histogram, reverse=True):
        tp += positives
        fp += negatives
        new_recall = tp / positive_count
        new_fpr = fp / negative_count
        new_precision = tp / (tp + fp)
        pr_auc += (new_recall - recall) * (precision + new_precision) / 2
        roc_auc += (new_fpr - fpr) * (recall + new_recall) / 2
        recall, fpr, precision = new_recall, new_fpr, new_precision
    return pr_auc, roc_auc


def quality(predictions, config, thresholds=()):
    score, label = F.col("score"), F.col("label")
    probability = F.greatest(F.lit(1e-15), F.least(score, F.lit(1 - 1e-15)))
    loss = -F.when(label == 1, F.log(probability)).otherwise(F.log1p(-probability))
    columns = [F.count("*").alias("n"), F.sum(label).alias("positive"), F.sum(loss).alias("loss")]
    for index, threshold in enumerate(thresholds):
        columns.extend([
            F.count(F.when(score >= threshold, 1)).alias(f"predicted_{index}"),
            F.count(F.when((score >= threshold) & (label == 1), 1)).alias(f"tp_{index}"),
        ])
    # One row per score bucket, even when millions of scores are produced.
    bucket_id = F.least(F.floor(score * config["auc_bins"]), F.lit(config["auc_bins"] - 1))
    buckets = predictions.groupBy(bucket_id.alias("bucket")).agg(*columns).collect()
    n = sum(row.n for row in buckets)
    positives = sum(row.positive for row in buckets)
    pr, roc = auc([(row.bucket, row.positive, row.n - row.positive) for row in buckets],
                  positives, n - positives)
    result = {"rows": n, "pr_auc": pr, "roc_auc": roc,
              "log_loss": sum(row.loss for row in buckets) / n}
    if not math.isfinite(result["log_loss"]):
        raise FloatingPointError("Non-finite evaluation loss")
    result["thresholds"] = []
    for index, threshold in enumerate(thresholds):
        predicted = sum(row[f"predicted_{index}"] for row in buckets)
        tp = sum(row[f"tp_{index}"] for row in buckets)
        tn = n - positives - predicted + tp
        result["thresholds"].append({
            "threshold": threshold,
            "accuracy": (tp + tn) / n,
            "precision": tp / predicted if predicted else 0.0,
            "recall": tp / positives,
        })
    return result


def time_predictions(predictions, expected_rows, config, measure_quality):
    start = perf_counter()
    predictions = predictions.cache()
    try:
        summary = predictions.agg(F.count("score"), F.sum("score")).first()
        seconds = perf_counter() - start
        if summary[0] != expected_rows or not math.isfinite(summary[1]):
            raise RuntimeError("Prediction count or scores are invalid")
        metrics = quality(predictions, config, config["thresholds"]) if measure_quality else None
        return seconds, metrics
    finally:
        predictions.unpersist(blocking=True)
