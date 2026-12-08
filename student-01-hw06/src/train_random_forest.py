import json
from itertools import product
from urllib.request import urlopen

from pyspark.ml.classification import RandomForestClassifier

from src.data import FEATURES


def parameter_grid(config):
    settings = config["forest"]
    grid = settings["grid"]
    fixed = {name: value for name, value in settings.items() if name != "grid"}
    for values in product(*grid.values()):
        yield dict(zip(grid, values)) | fixed


def fit(train, params, seed):
    return RandomForestClassifier(seed=seed, bootstrap=True, **params).fit(train)


def describe(model):
    return {
        "num_trees": model.getNumTrees,
        "tree_depths": [tree.depth for tree in model.trees],
        "feature_importances": dict(zip(FEATURES, model.featureImportances.toArray().tolist())),
    }


def capture_stages(context, group):
    tracker = context.statusTracker()
    jobs = [tracker.getJobInfo(job) for job in tracker.getJobIdsForGroup(group)]
    stage_ids = {stage for job in jobs if job is not None for stage in job.stageIds}
    url = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/stages?status=complete"
    with urlopen(url, timeout=20) as response:
        stages = json.load(response)
    rows = []
    for stage in sorted(stages, key=lambda value: value["stageId"]):
        if stage["stageId"] in stage_ids:
            rows.append({
                "stage_id": stage["stageId"],
                "name": stage["name"],
                "tasks": stage["numTasks"],
                "executor_run_ms": stage.get("executorRunTime", 0),
                "shuffle_read_bytes": stage.get("shuffleReadBytes", 0),
                "shuffle_write_bytes": stage.get("shuffleWriteBytes", 0),
                "memory_spill_bytes": stage.get("memoryBytesSpilled", 0),
                "disk_spill_bytes": stage.get("diskBytesSpilled", 0),
            })
    if not rows:
        raise RuntimeError("Spark UI did not return completed random forest stages")
    return rows
