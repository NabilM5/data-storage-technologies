# Homework 5 — Distributed K-Means

Cluster synthetic monthly bike-share rider profiles. The custom trainer uses
PySpark RDDs and NumPy. Spark ML KMeans is the comparison implementation.

## Run it

Use Python 3.11–3.13 and JDK 17 or 21 on macOS or Linux. The project uses
PySpark 4.0.1. A local run uses four Spark task slots, eight input partitions,
and a 3 GiB JVM heap. Allow about 6 GiB of available RAM and 2 GB of disk for
dependencies, Spark temporary files, and Parquet output. For Java compatibility,
see the [Spark 4.0.1 documentation](https://spark.apache.org/docs/4.0.1/).

From this folder, create a Python environment and install dependencies once.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
java -version
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
```

On macOS, if you have multiple Java versions, select JDK 21 before running Spark.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
```

| Task | Command |
|---|---|
| Regenerate the 64-row control CSV and print its SHA-256 | `python -m src.data --control` |
| Generate and save the full prepared data under `data/` | `python -m src.data` |
| Run all automated tests | `python -m pytest -q` |
| Run the full study and benchmark | `python -m src.run` |
| Regenerate Parquet assignments from the saved full-run centers | `python -m src.run --predict` |
| Check the pipeline quickly on 5,000 training rows | `python -m src.run --smoke` |

The full command generates the data itself and takes several minutes. The
optional prepared Parquet export is useful for inspecting the dataset. The
smoke run writes separately to `results/smoke/`. The full run replaces the
tables and files in its output folder. Paths are relative to this project.

## Data and experiment

One row represents one synthetic rider in one month. Its integer ID is stable.
The eight features, raw units, generation weights, seeds, and clipping bounds
are in [configs/data.yaml](configs/data.yaml). The generator combines two
activity levels with two bike preferences and adds seeded Gaussian noise to
each feature. It injects a few extreme trip durations to exercise clipping.
There are no downloaded files or rider records.

The cleaner rejects rows with null, NaN, or infinite features and clips
remaining values to the configured domain limits. Scaling uses the working
set's mean and population standard deviation. The fixed 1,024 holdout rows
have disjoint IDs and use those same scaling parameters. A seeded hash picks
about 10% of working rows for the elbow and initialization study. Both
implementations fit on the full one million working rows in the benchmark.

The custom implementation broadcasts the centers, uses bounded NumPy blocks
to assign points in each Spark partition, and merges up to one aggregate per
cluster per partition. Empty clusters keep their old centers. Ties use the
first center. Random initialization samples IDs without replacement.
K-means++ samples proportionally to squared distance to the closest existing
center. The driver receives only selected centers and cluster aggregates.

Each benchmark method gets one warm-up and five measured runs. The seed is
paired across methods. Spark ML uses `k-means||`, so it may choose different
initial centers for the same seed. The CSV records preparation separately from
fit and assignment time. The assignment step forces all labels and squared
distances to be evaluated. Silhouette uses squared Euclidean distance on the
same holdout. The peak is sampled process-tree RSS during fit and assignment.

## Output

- [report.md](report.md) explains the results and the choice of algorithm.
- `results/data_profile.json` contains row counts, feature statistics, and the
  control CSV checksum. `results/environment.json` records the run settings.
- `results/study.csv` contains every initialization and silhouette run.
  `results/elbow.csv` contains the values used to draw `results/elbow.png`.
- `results/raw_measurements.csv` contains the warm-ups and measured runs.
- `results/centers.json` and `results/history.csv` show the full run for seed
  11. History WCSS uses the centers at the start of the iteration. Final WCSS
  is recomputed for the saved centers.
- `results/tests.txt` records the automated checks.
- The prediction command writes `id`, `prediction`, and `squared_distance`
  to the ignored `results/predictions.parquet/` folder. It reads the result
  back and checks its row count and WCSS against the saved model. The verified
  output is in `results/predictions_check.txt`.

## Screenshot evidence

| Evidence | What it shows |
|---|---|
| [01 · Automated tests](results/screenshots/01_tests.png) | All 16 tests passed |
| [02 · Full run](results/screenshots/02_full_run.png) | One million training rows, four selected clusters, and a completed benchmark |
| [03 · Data profile](results/screenshots/3_data_profile.png) | Row count, eight features, and eight Spark partitions |
| [04 · Convergence](results/screenshots/04_convergence.png) | WCSS falls across iterations, and each iteration assigns one million points |
| [05 · Initialization](results/screenshots/05_initialization.png) | Random and k-means++ starts across seeds, with silhouette scores for candidate values of k |
| [06 · Elbow chart](results/screenshots/06_elbow.png) | WCSS levels off after k = 4 |
| [07 · Benchmark](results/screenshots/07_benchmark.png) | Fit time, assignment time, quality, and peak memory for both implementations |
| [08 · Parquet assignments](results/screenshots/08_predictions.png) | The saved centers reproduce one million assignments and the final WCSS |
