# Homework 6 — Distributed logistic regression and random forest

This project uses the 10-million-row synthetic dataset from Seminar 9. It
compares a custom PySpark SGD trainer with Spark LogisticRegression and
RandomForestClassifier. The [report](report.md) gives the measured results.

## Setup

Use Python 3.11–3.13 and Java 17 or 21 on macOS or Linux. The full configuration
uses four Spark task slots, a 4 GiB Java heap, and 24 input partitions. Allow
about 8 GiB of available memory and a few GB of free disk for dependencies and
Spark temporary files. [Spark 4.0.1 environment requirements](https://spark.apache.org/docs/4.0.1/)

From `student-01-hw06`, run the following commands.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
java -version
```

On macOS with an installed Java 21, you can select it explicitly.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
```

## Commands

| Task | Command |
|---|---|
| Generate the ten million rows in Spark and save their split profile | `python -m src.run --only prepare` |
| Run all numerical and Spark tests | `python -m pytest -q` |
| Check the whole pipeline quickly on 20,000 rows | `python -m src.run --smoke` |
| Train and evaluate custom SGD | `python -m src.run --only sgd` |
| Train and evaluate Spark LogisticRegression | `python -m src.run --only spark_lr` |
| Train and evaluate the Spark random forest | `python -m src.run --only forest` |
| Run the full experiment and build the report | `python -m src.run` |
| Rebuild the report from saved full-run results | `python -m src.report` |

## Verify the submission

1. Run `python -m src.report` to rebuild the report, chart, consolidated timings,
   and metrics from the saved results. The generator checks that the model
   configurations, test row counts, and ID sums match. It also checks the
   model fingerprints when present.
2. Run `python -m src.run --only verify` to regenerate just the test IDs using
   the saved configuration and compare their count, sum, and fingerprint with
   `test_split` in `results/metrics.json`. The fingerprint combines the count,
   ID sum, and two sums of salted ID hashes into a SHA-256 digest. It stays the
   same when Spark reorders the rows and depends on more than the ID sum.
   The submitted fingerprint was recomputed from the original configuration.
   New experiment runs save it with each model.
3. Run `python -m src.run` to regenerate the 10-million-row experiment and record
   fresh timings for all three models in one run with shared preparation.
   Use `python -m src.run --smoke` for a smaller check that writes to
   `results/smoke/`. The PNG captures document the original submission run.
4. To see the forest stages live, open the Spark UI address printed by the
   training command and look under **Jobs** for `HW06 forest final fit, repeat 1`.
   The UI and its API are served by the running Spark application. After it
   exits, use the exported stage metrics in `results/forest_stages.csv`.

## Data and code

Each synthetic object has one unique `id`, binary `label`, and the seminar's
five unit-scale features. In the label formula, `x1` raises the score, `x2`
lowers it, `x3` contributes a sine term, and `x4` and `x5` interact. The
generator uses the seminar's `xxhash64` key and threshold, with a separate
stable hash for the 70/15/15 train, validation, and test split. The generator
needs no download. The configured seed is shared by the SGD initialization,
SGD batch hash, and Spark forest.

- `src/data.py` generates, splits, caches, and profiles the data.
- `src/distributed_logreg.py` implements logistic loss, partial gradients,
  regularized updates, and early stopping.
- `src/train_random_forest.py` defines the forest grid and saves stage metrics.
- `src/evaluate.py` scores all three models with the same metric definitions.
- `src/run.py` runs training and saves the experiment artifacts.
- [configs/experiment.yaml](configs/experiment.yaml) records the parameters and
  resource budget.

## Evidence

| File | Contents |
|---|---|
| `results/data_profile.json`, `results/environment.json` | Row counts, class shares, schema, seeds, and Spark resources |
| `results/learning_curve.csv`, `results/learning_curve.png` | Selected SGD configuration's learning history and plot |
| `results/*_trials.json` | All validation trials and timings |
| `results/metrics.json`, `results/raw_measurements.csv` | Common test metrics, original per-repeat timings, and estimated total cost |
| `results/forest_stages.csv` | Stages from the first final forest fit, captured from the running Spark UI API |
| `results/tests.txt`, `results/full_run.txt` | Test and experiment logs |

### Screenshots and learning curve

These images document the submitted 10-million-row run.

| Evidence | What it shows |
|---|---|
| [01 · Tests](results/screenshots/01_tests.png) | The original test run shows 10 passing tests and 87% coverage for `src/distributed_logreg.py` |
| [02 · Full run](results/screenshots/02_full_run.png) | The experiment processed 10 million rows and completed all three fits per model |
| [03 · Data profile](results/screenshots/03_data_profile.png) | Five features and 24 Spark partitions per split |
| [04 · SGD learning curve](results/learning_curve.png) | Validation-monitor log loss fell from 0.6574 to 0.4057 over 24 updates |
| [05 · Forest tuning](results/screenshots/05_forest_tuning.png) | The terminal shows all eight validation trials |
| [06 · Forest shuffle](results/screenshots/06_forest_shuffle.png) | Stages 937 and 938 exchanged 2,124,066 bytes with zero disk spill |
| [07 · Model comparison](results/screenshots/07_model_comparison.png) | Original comparison on the shared test split. The report adds estimated totals |
| [08 · Timings](results/screenshots/08_raw_timings.png) | Original fit, prediction, and tuning timings for three repeats per model |

The coursework connection is Week 6 for partial sums and the shuffle,
Week 7 for reproducible hashing, Week 8 for broadcast parameters and
iteration history, and Week 9 for the dataset, classifier training, and
validation protocol.
