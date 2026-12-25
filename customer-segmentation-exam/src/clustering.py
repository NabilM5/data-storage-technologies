from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F

FEATURES = ("recency", "frequency", "monetary")
PARTITIONS = 4
MODEL_PARAMS = {"seed": 42, "maxIter": 30, "initMode": "k-means||", "distanceMeasure": "euclidean"}
MODEL_VERSION = "spark-rfm-v1"


def standardize(rfm):
    parameters = {}
    aggregates = []
    for name in FEATURES:
        aggregates.extend([F.avg(name).alias(f"{name}_mean"), F.stddev_samp(name).alias(f"{name}_std")])
    stats = rfm.agg(*aggregates).first()
    for name in FEATURES:
        mean, std = stats[f"{name}_mean"], stats[f"{name}_std"]
        if std is None or std <= 0:
            raise ValueError(f"Cannot standardize {name}: sample deviation is {std}")
        parameters[name] = {"mean": mean, "sample_stddev": std}
        rfm = rfm.withColumn(f"{name}_z", (F.col(name) - mean) / std)
    vectors = VectorAssembler(inputCols=[f"{name}_z" for name in FEATURES], outputCol="features")
    prepared = vectors.transform(rfm).select("customer_id", "features")
    return prepared.repartition(PARTITIONS, "customer_id").sortWithinPartitions("customer_id"), parameters


def fit_models(vectors):
    metrics = []
    predictions = {}
    evaluator = ClusteringEvaluator(metricName="silhouette", distanceMeasure="squaredEuclidean")
    for k in (2, 4):
        model = KMeans(k=k, **MODEL_PARAMS).fit(vectors)
        predicted = model.transform(vectors).cache()
        predictions[k] = predicted
        metrics.append({
            "k": k,
            "sse": model.summary.trainingCost,
            "silhouette": evaluator.evaluate(predicted),
            "sizes": model.summary.clusterSizes,
            "params": MODEL_PARAMS | {"partitions": PARTITIONS, "silhouette_distance": "squaredEuclidean"},
        })
    winner = max(metrics, key=lambda result: (result["silhouette"], -result["k"]))["k"]
    for result in metrics:
        result["selected"] = result["k"] == winner
    return winner, metrics, predictions[winner].select("customer_id", "prediction")
