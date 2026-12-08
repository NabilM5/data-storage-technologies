import argparse
import csv
import json

from src.settings import ROOT, save_csv, save_json


METHODS = {"sgd": "Custom SGD", "spark_lr": "Spark LogisticRegression", "forest": "Spark Random Forest"}


def plot_curve(out):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    with (out / "learning_curve.csv").open() as file:
        rows = list(csv.DictReader(file))
    iterations = [int(row["iteration"]) for row in rows]
    fig, (loss, pr) = plt.subplots(2, 1, figsize=(7, 5), sharex=True, layout="constrained")
    loss.plot(iterations, [float(row["train_loss"]) for row in rows], label="Train batch objective")
    loss.plot(iterations, [float(row["validation_loss"]) for row in rows], label="Validation log loss")
    loss.set_ylabel("Loss")
    loss.legend()
    pr.plot(iterations, [float(row["PR-AUC"]) for row in rows], color="tab:green")
    pr.set(xlabel="SGD update", ylabel="Validation PR-AUC")
    for chart in (loss, pr):
        chart.grid(alpha=0.25)
    fig.savefig(out / "learning_curve.png", dpi=140)
    plt.close(fig)


def read_json(out, name):
    return json.loads((out / name).read_text())


def format_parameters(params, keys):
    return ", ".join(f"{key}={params[key]}" for key in keys)


def build_report(out):
    profile = read_json(out, "data_profile.json")
    environment = read_json(out, "environment.json")
    models = {method: read_json(out, f"{method}_metrics.json") for method in METHODS}
    config = models["sgd"]["configuration"]
    test = profile["splits"]["test"]
    if any(model["configuration"] != config or model["test"]["rows"] != test["rows"]
           or model["test_id_sum"] != test["id_sum"] for model in models.values()):
        raise ValueError("Run all three models with the same configuration and test split")
    fingerprints = {model.get("test_id_fingerprint") for model in models.values()}
    fingerprint = test.get("id_fingerprint")
    if fingerprints != {None} and (not fingerprint or fingerprints != {fingerprint}):
        raise ValueError("The model test ID fingerprints must match the data profile")
    split_check = f"The three models agree on the test row count and ID sum of {test['id_sum']:,}."
    if fingerprints != {None}:
        split_check += " Each model also records the matching test ID fingerprint."
    elif fingerprint:
        split_check += " The test ID fingerprint was computed by regenerating the split from the saved configuration."

    measurements = []
    setup_costs = {}
    for method in METHODS:
        model = models[method]
        setup = {
            "shared_preparation_seconds": profile["preparation_seconds"],
            "method_preparation_seconds": model["method_preparation_seconds"],
            "fixed_trial_seconds": model["chosen"]["trial_seconds"] if model["trials"] == 1 else 0.0,
        }
        setup_costs[method] = setup
        with (out / f"{method}_measurements.csv").open() as file:
            for row in csv.DictReader(file):
                total = sum(setup.values()) + sum(
                    float(row[key]) for key in ("fit_seconds", "prediction_seconds", "tuning_seconds")
                )
                measurements.append(row | setup | {"estimated_total_seconds": total})
    save_csv(out / "raw_measurements.csv", measurements)

    eligible = [method for method in METHODS
                if models[method]["chosen"]["fit_seconds"] <= config["fit_budget_seconds"]]
    choice = max(
        eligible, key=lambda method: models[method]["chosen"]["validation"]["pr_auc"]
    ) if eligible else None
    save_json(out / "metrics.json", {
        "selection_metric": config["selection_metric"],
        "fit_budget_seconds": config["fit_budget_seconds"],
        "selected_for_batch_use": choice,
        "test_split": test,
        "threshold": config["threshold"],
        "models": models,
    })
    plot_curve(out)

    profile_rows, model_rows, threshold_rows, study_rows, coefficient_rows = [], [], [], [], []
    for name, part in profile["splits"].items():
        profile_rows.append(f"| {name} | {part['rows']:,} | {part['positive_share']:.2%} |")
    params_keys = {
        "sgd": ["rate", "l2"], "spark_lr": ["regParam", "maxIter"],
        "forest": ["numTrees", "maxDepth", "maxBins", "featureSubsetStrategy"],
    }
    for method, name in METHODS.items():
        model = models[method]
        metrics = model["test"]
        cutoff = next(row for row in metrics["thresholds"] if row["threshold"] == config["threshold"])
        params = format_parameters(model["parameters"], params_keys[method])
        estimate = (
            sum(setup_costs[method].values()) + model["tuning_seconds"]
            + model["fit_median_seconds"] + model["prediction_median_seconds"]
        )
        model_rows.append(
            f"| {name} | {params} | {metrics['pr_auc']:.4f} | {metrics['roc_auc']:.4f} | "
            f"{metrics['log_loss']:.4f} | {cutoff['accuracy']:.4f} | {cutoff['precision']:.4f} | "
            f"{cutoff['recall']:.4f} | {model['fit_median_seconds']:.2f} | "
            f"{model['prediction_median_seconds']:.2f} | {model['tuning_seconds']:.2f} | {estimate:.2f} |"
        )
        for row in metrics["thresholds"]:
            threshold_rows.append(
                f"| {name} | {row['threshold']:.1f} | {row['precision']:.4f} | {row['recall']:.4f} |"
            )
    sgd_trials = read_json(out, "sgd_trials.json")
    for row in sgd_trials:
        p, metrics, details = row["parameters"], row["validation"], row["details"]
        study_rows.append(
            f"| {p['rate']:g} | {p['l2']:g} | {details['iterations']} | "
            f"{metrics['pr_auc']:.4f} | {metrics['log_loss']:.4f} | {row['fit_seconds']:.2f} | "
            f"`{details['stop_reason']}` |"
        )
    for feature in profile["features"]:
        a = models["sgd"]["model"]["coefficients"][feature]
        b = models["spark_lr"]["model"]["coefficients"][feature]
        coefficient_rows.append(f"| {feature} | {a:+.4f} | {b:+.4f} |")

    trees = models["forest"]["model"]
    importances = ", ".join(f"{name} {value:.6f}" for name, value in trees["feature_importances"].items())
    with (out / "forest_stages.csv").open() as file:
        stages = list(csv.DictReader(file))
    histogram = [
        row for previous, row in zip(stages, stages[1:])
        if previous["name"].startswith("mapPartitions at RandomForest.scala")
        and row["name"].startswith("collectAsMap at RandomForest.scala")
    ]
    examples = histogram or stages
    stage = max(examples, key=lambda row: int(row["shuffle_read_bytes"]))
    names = ", ".join(sorted({row["name"].split(" at ")[0] for row in stages}))
    sgd = models["sgd"]
    lr = models["spark_lr"]
    at_limit = sum(trial["details"]["stop_reason"] == "max_iter" for trial in sgd_trials)
    with (out / "learning_curve.csv").open() as file:
        history = list(csv.DictReader(file))
    first_loss = float(history[0]["validation_loss"])
    last_loss = float(history[-1]["validation_loss"])
    signs = sum(
        sgd["model"]["coefficients"][key] * lr["model"]["coefficients"][key] > 0
        for key in profile["features"]
    )
    if choice:
        selected = models[choice]
        conclusion = (
            f"I chose **{METHODS[choice]}** for batch retraining. It reached validation "
            f"PR-AUC {selected['chosen']['validation']['pr_auc']:.4f} with a "
            f"{selected['chosen']['fit_seconds']:.2f} s validation-stage fit within the "
            f"{config['fit_budget_seconds']} s budget. Its final test PR-AUC was "
            f"{selected['test']['pr_auc']:.4f}. "
        )
    else:
        conclusion = f"No candidate met the {config['fit_budget_seconds']} s fit budget. "
    full = out == ROOT / "results"
    prefix = "results/" if full else ""
    path = ROOT / "report.md" if full else out / "report.md"
    report = f"""# Homework 6 — Distributed classification

## Data and protocol

The [Week 9 generator]({prefix}data_profile.json) produced {profile['rows']:,} independent synthetic
objects with a unique integer ID, five numeric features in [0, 1), and a binary
label. The label combines linear terms, a sine term, an interaction, and noise.
The noise and ID stay out of the feature vector. Each ID is assigned to one
split by the seminar's stable 70/15/15 hash rule. The five features share the
same range, so both linear models use the raw scale. There are no fitted
preprocessing statistics.

| Split | Rows | Positive share |
|---|---:|---:|
{chr(10).join(profile_rows)}

PR-AUC was fixed as the primary metric, with a test decision threshold of
{config['threshold']}. The shared evaluator reports binned, trapezoidal
approximations of PR-AUC and ROC-AUC. It groups probabilities into
{config['auc_bins']:,} equal-width bins and treats scores in the same bin as ties.
The areas can differ from scores computed by sorting at full precision.
Average precision uses a step-weighted sum of precision over recall increases.
Log loss and threshold counts use individual scores, with probabilities clipped
only for logarithms.

A four-score test deliberately puts a positive and negative in the same bin
when using 1,000 bins.
Exact ranking with the same trapezoidal rule gives PR-AUC 0.791667 and ROC-AUC
0.750000. Binning gives 0.666667 and 0.625000, a drop of 0.125 in each area on
this fixture. This example demonstrates the effect of a tie created by binning.

Validation data guided SGD and forest tuning. Spark LogisticRegression used
fixed parameters. Test quality uses the first final fit for each model on the
same {test['rows']:,} rows. {split_check}

## Custom SGD

Each step broadcasts the weight vector and bias. Each partition sums the
gradient vector, bias gradient, logistic loss, and count over its portion
of one of {config['sgd']['batches']} hash batches. A tree reduction combines these small states.
The driver divides by the processed count and adds L2 gradient λw before
updating. The objective adds λ‖w‖²/2 and leaves the intercept unpenalized.
Log loss uses logaddexp on the signed margin. Only O(d) values per partition
are combined in each step, and training records stay on Spark workers.

One batch uses about 1/{config['sgd']['batches']} of the training set.
This gives {config['sgd']['batches']} updates per cycle through the rows.
The cached blocks are scanned to select each batch. A smaller step
usually needs more updates, while too large a step can oscillate. Stronger
L2 shrinks the weights. The best validation-monitor log-loss checkpoint is
restored, and training stops after {config['sgd']['patience']} updates without
an improvement greater than {config['sgd']['min_delta']:g}, or at
{config['sgd']['max_iter']} updates. The
fixed monitor contains {sgd['monitor_rows']:,} validation examples. Full
validation PR-AUC selects the configuration.

| Step | L2 | Updates | Validation PR-AUC | Validation log loss | Fit (s) | Stop reason |
|---:|---:|---:|---:|---:|---:|---|
{chr(10).join(study_rows)}

In this experiment, {at_limit} of {len(sgd_trials)} SGD trials reached the
{config['sgd']['max_iter']}-update cap. A separate 1,000-row automated test
triggers validation patience after three updates and checks the returned
checkpoint against the minimum validation loss.

The selected SGD configuration was {format_parameters(sgd['parameters'], params_keys['sgd'])}.
It restored step {sgd['model']['best_iteration']} and stopped at step
{sgd['model']['iterations']} (`{sgd['model']['stop_reason']}`). Monitor log loss
went from {first_loss:.4f} after the first update to {last_loss:.4f} after the last.
The chart uses [learning_curve.csv]({prefix}learning_curve.csv). Training loss refers to the
batch objective before its update. Validation loss and PR-AUC use the new
weights after each update.

![SGD learning curve]({prefix}learning_curve.png)

## Spark forest and stage evidence

The [validation grid]({prefix}forest_trials.json) covered two tree counts, two
depth limits, and two feature strategies. I used 16 bins because the features
are continuous in [0, 1) and the grid targets shallow trees under a fixed
histogram-memory budget. More bins can resolve finer thresholds and also
increase histogram memory and exchange. Each tree uses a bootstrap sample
at rate 0.5. With `sqrt`, nodes also sample candidate features. With `all`,
bootstrap sampling still varies the trees. Trees can be trained in parallel
because no tree depends on the predictions of its predecessors. Boosting
uses the current ensemble's errors to build the next tree.

The [Spark UI stage export]({prefix}forest_stages.csv) contains {len(stages)}
completed stages from the first final forest fit. Observed actions include
{names}. Split discovery samples candidate thresholds. The split search builds
local weighted class counts by node, feature, and bin, then combines them by key to
choose splits. Stage {stage['stage_id']} (`{stage['name']}`) ran {stage['tasks']}
tasks and reported {int(stage['shuffle_read_bytes']):,} shuffle-read bytes
and {int(stage['disk_spill_bytes']):,} disk-spill bytes. On this laptop the
shuffle still exercises Spark's stages within one host.
[Spark's histogram merge implementation](https://github.com/apache/spark/blob/v4.0.1/mllib/src/main/scala/org/apache/spark/ml/tree/impl/RandomForest.scala)

The selected forest has {trees['num_trees']} trees and realized depths
{trees['tree_depths']}. Its impurity-based importances are {importances}.
These values can favor features with more available splits and divide or
shift credit between correlated features. They describe the fitted forest and
cannot establish causal effects.

## Test results and cost

| Model | Parameters | PR-AUC | ROC-AUC | Log loss | Accuracy | Precision | Recall | Fit median (s) | Predict median (s) | Tuning (s) | Estimated total (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
{chr(10).join(model_rows)}

Each time median comes from {config['repeats']} final repeats on cached inputs.
Tuning time covers the parameter search, including trial fits and validation
scoring. Spark LogisticRegression performed no parameter search. Its fixed
configuration had one preliminary fit and validation pass, which took
{setup_costs['spark_lr']['fixed_trial_seconds']:.2f} s and is counted separately
in the total.

**Estimated total** sums the measured stages for starting with the source and
scoring one batch. Each model is charged {profile['preparation_seconds']:.2f} s
for shared preparation (row generation, feature assembly, splitting, and
caching), its own preparation, the tuning or fixed trial, one median final
fit, and one median prediction pass. SGD adds
{sgd['method_preparation_seconds']:.2f} s to prepare its blocks and validation
monitor. Its fitting time includes validation monitoring. Spark startup,
test metric aggregation, fingerprint verification, and deployment are outside
the measured stages. The {config['fit_budget_seconds']} s selection budget
applies to the candidate fit time.

The timing CSV keeps the original per-repeat values. It also records the
one-time components and an estimated total using each repeat's fit and
prediction times. [Raw measurements]({prefix}raw_measurements.csv)

Spark {environment['spark']} ran with `{environment['master']}`, one JVM executor,
up to {environment['python_task_slots']} Python worker task slots, a
{environment['driver_memory']} heap, and {environment['partitions']} partitions per input split.

| Feature | Custom SGD coefficient | Spark LR coefficient |
|---|---:|---:|
{chr(10).join(coefficient_rows)}

The coefficient signs agree for {signs} of {len(profile['features'])} features.
Custom SGD and Spark LR test log losses are {sgd['test']['log_loss']:.4f} and
{lr['test']['log_loss']:.4f}. Their PR-AUC values are {sgd['test']['pr_auc']:.4f}
and {lr['test']['pr_auc']:.4f}. SGD monitors the validation subset for early
stopping. Spark optimizes the full training objective with fixed L2. Finite
iteration budgets can leave differences in
coefficient size and probability calibration.

| Model | Threshold | Precision | Recall |
|---|---:|---:|---:|
{chr(10).join(threshold_rows)}

Lower thresholds predict more positives and usually raise recall at the
cost of precision. The three settings above illustrate that trade-off.

## Conclusion

{conclusion}The result applies to this {profile['rows']:,}-row synthetic problem,
its feature distribution, and one local Spark host. The generator favors
models that can use nonlinear patterns. A real deployment would need
domain-specific validation and a latency or batch-throughput check.
"""
    if full:
        report += """
## Screenshots and learning curve

These images document the submitted 10-million-row run.

- Reproducibility and data splits. [Saved test log](results/screenshots/01_tests.png), [completed experiment](results/screenshots/02_full_run.png), [data profile](results/screenshots/03_data_profile.png).
- Model training and Spark execution. [Full-run SGD learning curve](results/learning_curve.png), [forest validation grid in the terminal](results/screenshots/05_forest_tuning.png), [forest shuffle metrics](results/screenshots/06_forest_shuffle.png).
- Test quality and measured cost. [Original three-model comparison](results/screenshots/07_model_comparison.png), [original individual timings](results/screenshots/08_raw_timings.png), [timings CSV with total estimates](results/raw_measurements.csv).
"""
    path.write_text(report, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    build_report(ROOT / "results" / "smoke" if args.smoke else ROOT / "results")


if __name__ == "__main__":
    main()
