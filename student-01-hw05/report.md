# Homework 5 — Clustering at scale

## Problem and data

I grouped synthetic rider-month profiles using eight numeric features covering
trip frequency, travel habits, and bike preference. Stable integer IDs and
seeded generation reproduce the input. Invalid values are rejected and
outliers are clipped to the feature bounds. The scaler is fitted on the
working set alone. It yielded 1,000,000 points in eight partitions and a
separate fixed holdout of 1,024 points. The run rejected zero rows and
clipped 40 trip-duration values. The [contract](configs/data.yaml) lists the
eight features and the [data profile](results/data_profile.json) records all
feature statistics.

[Data profile screenshot](results/screenshots/3_data_profile.png)

## Distributed method and checks

I broadcast the centers, assign points using squared Euclidean distance,
and reduce the count, coordinate sum, and WCSS for each cluster. For example,
points `(0, 1)` and `(2, 1)` around center `(1, 1)` contribute count 2,
sum vector `(2, 2)`, and WCSS 2. Each partition sends up to k such records.
The driver divides each sum by its count and retains the old center for an
empty cluster. One iteration takes O(Nkd) work and communicates O(pkd) values
across p partitions. The local Spark run exercises this exchange on one host.

Each iteration checks that its count sums to N and that WCSS is nonincreasing
within a relative tolerance of 10⁻⁹ with an absolute floor of 10⁻⁹. In the seed
11 [history](results/history.csv), WCSS fell from 2,515,036 to 1,312,047 and the
maximum center shift reached zero in three iterations. The tests compare
centers, assignments, and WCSS against a separate local implementation on 64
points and cover empty inputs, empty clusters, identical points, invalid
features, and fixed-seed reproducibility.

[16 passing tests](results/screenshots/01_tests.png) ·
[Convergence history](results/screenshots/04_convergence.png) ·
[Parquet assignment check](results/screenshots/08_predictions.png)

## Initialization and cluster count

![WCSS elbow for five values of k](results/elbow.png)

On 100,022 working points selected by a seeded hash, the seed 11 curve drops
from 294,044 at k=3 to 130,934 at k=4, then by only 2.4% at k=5. The five-seed
median silhouette is **0.801 at k=4** and **0.629 at k=5** on the same holdout.
At k=4, k-means++ found the 130,934 solution in three of five starts and
random initialization found it once. Their median iteration counts were 4 and
30, respectively. The high WCSS of weak starts is consistent with a center
being used to split one group while another center covers two groups.
The [elbow values](results/elbow.csv) and [all study
runs](results/study.csv) include the weaker results and the iteration-limit stops.

[Initialization comparison](results/screenshots/05_initialization.png) ·
[Elbow chart evidence](results/screenshots/06_elbow.png)

The full seed 11 [centers](results/centers.json) give groups of 249,989–250,016
riders. Their profiles combine about 30 or 50 monthly rides with about 32%
or 68% electric-bike use. Their scaled RMS radii are 1.142–1.150. The elbow,
holdout silhouette, and these interpretable groups support k=4.

## Benchmark on one million rows

Both methods used Spark 4.0.1, `local[4]`, a 3 GiB JVM heap, the same cached
standardized input, `maxIter=30` and `tol=0.0001`. The five measured seed
pairs follow one warm-up per method. The custom trainer uses k-means++ and
Spark ML uses k-means||, so initial centers can differ.

| Implementation | N | d | k | Partitions | Iterations | WCSS | Silhouette | Fit (s) | Assign (s) | Peak RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Custom PySpark | 1,000,000 | 8 | 4 | 8 | 3 | 1,312,047 | 0.801 | 0.830 | 1.194 | 1,755.2 |
| Spark MLlib | 1,000,000 | 8 | 4 | 8 | 3 | 1,312,047 | 0.801 | 3.280 | 0.429 | 1,761.9 |

The table shows medians, with the maximum sampled RSS for each method.
RSS samples cover Python, the JVM, and workers in the shared session during
fit and assignment. Common data preparation took 7.600 s and building the
custom block cache took another 1.335 s. Custom fit ranged from 0.734 to 3.584 s
and MLlib fit ranged from 2.673 to 3.630 s. The custom trainer had lower median
fit time and MLlib had lower median assignment time.

Four custom runs matched MLlib within rounding. Custom seed 44 hit the iteration
limit at WCSS 2,910,962 and silhouette 0.458. MLlib reached the same strong
objective in all five runs. The [raw measurements](results/raw_measurements.csv)
show why median quality alone hides initialization risk. Timing includes the
respective fit APIs and assignment expressions. It reflects this data, cache,
initialization, and one laptop.

[Full run screenshot](results/screenshots/02_full_run.png) ·
[Benchmark screenshot](results/screenshots/07_benchmark.png)

## BIRCH, DBSCAN, and conclusion

**BIRCH.** A clustering feature stores N, the vector sum LS, and SS, the sum
of squared vector norms. For disjoint groups, CFs add componentwise. The
centroid is LS/N and squared RMS radius is SS/N − ‖LS/N‖². I would test diameter
thresholds on scaled points using the measured within-group radii as a scale
reference and track compression and grouping quality. A small threshold
creates many microclusters and uses more memory. A large one can merge nearby
groups. BIRCH is useful if repeated scans become too expensive and a compact
CF tree can summarize the stream. Its result can depend on arrival order.

**DBSCAN.** `eps` sets the neighborhood radius and `minPts` is the minimum
number of points in that radius, including the point itself, for a core point.
Density connectivity can recover irregular shapes and isolate noise. Sparse
and dense groups can require different radii, and higher dimensions make
neighborhoods less informative and costlier to search. Splitting the search
across workers also requires handling neighbors across partition boundaries.

I would use K-Means for these four balanced, compact groups with similar spread
in eight dimensions. I would evaluate BIRCH for a tighter memory or scan
budget and DBSCAN for strongly irregular groups with meaningful noise.
