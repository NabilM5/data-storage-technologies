import json
import os
import sys
from pathlib import Path

import yaml
from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data/ml-20m"
PARTS = ROOT / "data/parts"
MODELS = ROOT / "data/models"
RESULTS = ROOT / "results"


def load_config():
    return yaml.safe_load((ROOT / "configs/als.yaml").read_text())


def start_spark(config):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master(f"local[{config['cores']}]")
        .appName("HW07 ALS")
        .config("spark.driver.memory", config["driver_memory"])
        .config("spark.sql.shuffle.partitions", config["partitions"])
        .config("spark.ui.showConsoleProgress", "false")
        # ALS writes gigabytes of shuffle files. Delete the old ones every minute.
        .config("spark.cleaner.periodicGC.interval", "1min")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    # ALS needs this folder to save checkpoints and free the disk during training.
    spark.sparkContext.setCheckpointDir(str(ROOT / "data/checkpoints"))
    return spark


def read_part(spark, name):
    return spark.read.parquet(str(PARTS / f"part={name}"))


def save_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def load_json(path):
    return json.loads(path.read_text())
