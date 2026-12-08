import csv
import json
import os
import sys
from pathlib import Path

import yaml
from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parents[1]


def load_config():
    return yaml.safe_load((ROOT / "configs/experiment.yaml").read_text())


def start_spark(config):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master(f"local[{config['cores']}]")
        .appName("HW06 Classification")
        .config("spark.driver.memory", config["driver_memory"])
        .config("spark.sql.shuffle.partitions", config["partitions"])
        .config("spark.default.parallelism", config["partitions"])
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def save_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def save_csv(path, rows):
    with path.open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
