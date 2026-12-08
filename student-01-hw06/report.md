# Homework 6 — Distributed classification

## Data and protocol

The [Week 9 generator](results/data_profile.json) produced 10,000,000 independent synthetic
objects with a unique integer ID, five numeric features in [0, 1), and a binary
label. The label combines linear terms, a sine term, an interaction, and noise.
The noise and ID stay out of the feature vector. Each ID is assigned to one
split by the seminar's stable 70/15/15 hash rule. The five features share the
same range, so both linear models use the raw scale. There are no fitted
preprocessing statistics.

| Split | Rows | Positive share |
|---|---:|---:|
| train | 6,998,732 | 44.87% |
| validation | 1,499,922 | 44.87% |
| test | 1,501,346 | 44.89% |

PR-AUC was fixed as the primary metric, with a test decision threshold of
0.5. The shared evaluator integrates the ranking curves from
1,000 fixed probability bins. Log loss and threshold counts use
all scores at their original precision, with probabilities clipped only for
logarithms. Validation data guided SGD and forest tuning. Spark LogisticRegression
used fixed parameters. Test quality uses
the first final fit with fixed parameters on the same 1,501,346 rows.

## Custom SGD

Each step broadcasts the weight vector and bias. Each partition sums the
gradient vector, bias gradient, logistic loss, and count over its portion
of one of 4 hash batches. A tree reduction combines these small states.
The driver divides by the processed count and adds L2 gradient λw before
updating. The objective adds λ‖w‖²/2 and leaves the intercept unpenalized.
Log loss uses logaddexp on the signed margin. Only O(d) values per partition
are combined in each step, and training records stay on Spark workers.

One batch uses about 1/4 of the training set.
This gives 4 updates per cycle through the rows.
The cached blocks are scanned to select each batch. A smaller step
usually needs more updates, while too large a step can oscillate. Stronger
L2 shrinks the weights. The best validation-monitor log-loss checkpoint is
restored, and training stops after 4 updates without
a meaningful improvement or at 24 updates. The
fixed monitor contains 93,717 validation examples. Full
validation PR-AUC selects the configuration.

| Step | L2 | Updates | Validation PR-AUC | Validation log loss | Fit (s) |
|---:|---:|---:|---:|---:|---:|
| 0.25 | 0.001 | 24 | 0.9230 | 0.6282 | 18.54 |
| 1 | 0.001 | 24 | 0.9298 | 0.5168 | 16.35 |
| 3 | 0.001 | 24 | 0.9300 | 0.4045 | 18.02 |
| 3 | 0.03 | 24 | 0.9296 | 0.5112 | 17.27 |

The selected SGD configuration was rate=3.0, l2=0.001.
It restored step 24 and stopped at step
24 (`max_iter`). Monitor log loss
went from 0.6574 after the first update to 0.4057 after the last.
The chart uses [learning_curve.csv](results/learning_curve.csv). Training loss refers to the
batch objective before its update. Validation loss and PR-AUC use the new
weights after each update.

![SGD learning curve](results/learning_curve.png)

## Spark forest and stage evidence

The [validation grid](results/forest_trials.json) covered two tree counts, two
depth limits, and two feature strategies. I used 16 bins because the features
are continuous in [0, 1) and the grid targets shallow trees under a fixed
histogram-memory budget. More bins can resolve finer thresholds and also
increase histogram memory and exchange. Each tree uses a bootstrap sample
at rate 0.5. With `sqrt`, nodes also sample candidate features. With `all`,
bootstrap sampling still varies the trees. Trees can be trained in parallel
because no tree depends on the predictions of its predecessors. Boosting
uses the current ensemble's errors to build the next tree.

The [Spark UI stage export](results/forest_stages.csv) contains 16
completed stages from the first final forest fit. Observed actions include
aggregate, collectAsMap, flatMap, mapPartitions, take. Split discovery samples candidate thresholds. The split search builds
local weighted class counts by node, feature, and bin, then combines them by key to
choose splits. Stage 938 (`collectAsMap at RandomForest.scala:665`) ran 24
tasks and reported 2,124,066 shuffle-read bytes
and 0 disk-spill bytes. On this laptop the
shuffle still exercises Spark's stages within one host.
[Spark's histogram merge implementation](https://github.com/apache/spark/blob/v4.0.1/mllib/src/main/scala/org/apache/spark/ml/tree/impl/RandomForest.scala)

The selected forest has 8 trees and realized depths
[5, 5, 5, 5, 5, 5, 5, 5]. Its impurity-based importances are x1 0.302, x2 0.120, x3 0.578, x4 0.000, x5 0.000.
These values can favor features with more available splits and divide or
shift credit between correlated features. They do not measure causal effects.

## Test results and cost

| Model | Parameters | PR-AUC | ROC-AUC | Log loss | Accuracy | Precision | Recall | Fit median (s) | Predict median (s) | Tuning (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Custom SGD | rate=3.0, l2=0.001 | 0.9299 | 0.9443 | 0.4045 | 0.8581 | 0.8709 | 0.8029 | 16.97 | 0.15 | 71.33 |
| Spark LogisticRegression | regParam=0.001, maxIter=40 | 0.9300 | 0.9445 | 0.3135 | 0.8619 | 0.8536 | 0.8357 | 7.81 | 0.50 | 0.00 |
| Spark Random Forest | numTrees=8, maxDepth=5, maxBins=16, featureSubsetStrategy=sqrt | 0.9620 | 0.9682 | 0.2498 | 0.9087 | 0.8999 | 0.8964 | 20.33 | 1.02 | 131.08 |

Each time median comes from 3 final fits on cached inputs.
[Raw measurements](results/raw_measurements.csv) separate fitting, forced prediction
materialization, and grid-wall time. SGD fit includes validation monitoring.
Spark LogisticRegression used fixed parameters, so its tuning cost is zero.
Shared data preparation took 17.60 s and creating
the SGD blocks and monitor took 28.73 s.
Spark 4.0.1 ran with `local[4]`, one JVM executor,
up to 4 Python worker task slots, a
4g heap, and 24 partitions per input split.

| Feature | Custom SGD coefficient | Spark LR coefficient |
|---|---:|---:|
| x1 | +2.5303 | +5.1443 |
| x2 | -1.5889 | -3.4699 |
| x3 | -2.9034 | -6.0070 |
| x4 | +0.5484 | +1.0579 |
| x5 | +0.5411 | +1.0568 |

The coefficient signs agree for 5 of 5 features.
Custom SGD and Spark LR test log losses are 0.4045 and
0.3135. Their PR-AUC values are 0.9299
and 0.9300. SGD monitors the validation subset for early
stopping. Spark optimizes the full training objective with fixed L2. Finite
iteration budgets can leave differences in
coefficient size and probability calibration.

| Model | Threshold | Precision | Recall |
|---|---:|---:|---:|
| Custom SGD | 0.3 | 0.6655 | 0.9927 |
| Custom SGD | 0.5 | 0.8709 | 0.8029 |
| Custom SGD | 0.7 | 0.9707 | 0.4096 |
| Spark LogisticRegression | 0.3 | 0.7569 | 0.9531 |
| Spark LogisticRegression | 0.5 | 0.8536 | 0.8357 |
| Spark LogisticRegression | 0.7 | 0.9259 | 0.6581 |
| Spark Random Forest | 0.3 | 0.8257 | 0.9495 |
| Spark Random Forest | 0.5 | 0.8999 | 0.8964 |
| Spark Random Forest | 0.7 | 0.9501 | 0.7860 |

Lower thresholds predict more positives and usually raise recall at the
cost of precision. The three settings above illustrate that trade-off.

## Conclusion

I chose **Spark Random Forest** for batch retraining. It reached validation PR-AUC 0.9621 with a 21.26 s validation-stage fit within the 60 s budget. Its final test PR-AUC was 0.9620. The result applies to this 10,000,000-row synthetic problem,
its feature distribution, and one local Spark host. The generator favors
models that can use nonlinear patterns. A real deployment would need
domain-specific validation and a latency or batch-throughput check.

## Screenshots and learning curve

These images document the submitted 10-million-row run.

- Reproducibility and data splits. [Saved test log](results/screenshots/01_tests.png), [completed experiment](results/screenshots/02_full_run.png), [data profile](results/screenshots/03_data_profile.png).
- Model training and Spark execution. [Full-run SGD learning curve](results/learning_curve.png), [forest validation grid in the terminal](results/screenshots/05_forest_tuning.png), [forest shuffle metrics](results/screenshots/06_forest_shuffle.png).
- Test quality and measured cost. [Three-model comparison](results/screenshots/07_model_comparison.png), [individual timing runs](results/screenshots/08_raw_timings.png), [raw timings CSV](results/raw_measurements.csv).
