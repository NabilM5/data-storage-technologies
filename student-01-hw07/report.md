# Homework 7 — Recommendations with Spark ALS on MovieLens 20M

**Short result.** The best ALS configuration is `rank=128, regParam=0.05, maxIter=20`.
On the test part it has RMSE 0.823 and P@10 0.0127. The simple popularity list has
P@10 0.0374, about 3 times better. ALS predicts ratings reasonably well, but its first
10 places often go to rare movies. Popularity also gives a full list to new users,
for whom ALS has no answer.

## Rules fixed before training

| Rule | Value |
|---|---|
| Ratings | explicit, `implicitPrefs=False` |
| Relevant movie | rating ≥ 4.0 in the evaluated part |
| k | 10, and P@10 is always divided by 10 |
| Main metric for the choice | P@10 on the validation part |
| Seen movies | movies from the training part are removed from all lists |
| Minimum ratings for popularity | 20 |
| User groups by training ratings | cold: 0, rare: 1–19, enough: 20 or more |
| Seed | 42 |

I did not change any rule of the assignment. One difference from the seminar code:
`nonnegative=False`, because the assignment does not ask for non-negative factors.
All parameters are in [configs/als.yaml](configs/als.yaml).

## 1. Split by time

For every user I sort ratings by `timestamp`, then by `movieId`. With `n` ratings:

```text
train_end = max(1, floor(0.70 * n))      rows 1 … train_end            → train
valid_end = max(train_end, floor(0.85 * n))  rows train_end+1 … valid_end → valid
                                         the rest                      → test
```

| Part | Rows | Users | Movies |
|---|---:|---:|---:|
| all | 20,000,263 | 138,493 | 26,744 |
| train | 13,939,850 | 138,493 | 20,668 |
| valid | 2,995,066 | 138,493 | 20,423 |
| test | 3,065,347 | 138,493 | 24,435 |

Example: user 36 has 20 ratings, so 14 go to train, 3 to valid and 3 to test
([split_example.csv](results/split_example.csv)).

| Check on the full data | Result |
|---|---|
| Duplicates removed | 0 |
| Rows before and after the split | 20,000,263 = 20,000,263 |
| Common (user, movie) pairs in train/valid, train/test, valid/test | 0, 0, 0 |
| Users with wrong order train → valid, valid → test | 0, 0 |
| Users with the same timestamp on both sides of a border | 35,787 and 33,023, ordered by `movieId` |
| Users without valid, without test | 0, 0 |

Nobody is without a part because every MovieLens 20M user has at least 20 ratings.
Shorter histories (1, 2 and 3 ratings) are checked in the tests.

| Cold start (not in train) | Users | Movies | Rows with a cold movie |
|---|---:|---:|---:|
| valid | 0 of 138,493 (0%) | 2,224 of 20,423 (10.9%) | 3,042 |
| test | 0 of 138,493 (0%) | 5,192 of 24,435 (21.2%) | 9,482 |

Source: [split_profile.json](results/split_profile.json).

## 2. ALS runs on the validation part

The plan had two steps. First, all 6 pairs of rank and regParam with 10 iterations.
Then the two best pairs by P@10 with 20 iterations. All runs use the same 138,493
validation users. P@10 is the average over all of them. R@10 and MAP@10 use the 133,193
users who have a relevant movie.

| rank | regParam | maxIter | RMSE | P@10 | R@10 | MAP@10 | User cov. | List cov. | fit, s | transform, s | top 10, s | User factors, MB | Movie factors, MB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 0.05 | 10 | 0.8024 | 0.001227 | 0.002693 | 0.000563 | 100% | 100% | 47 | 5 | 92 | 17.7 | 2.6 |
| 32 | 0.1 | 10 | 0.8110 | 0.000009 | 0.000024 | 0.000003 | 100% | 100% | 48 | 5 | 97 | 17.7 | 2.6 |
| 64 | 0.05 | 10 | 0.8045 | 0.004545 | 0.009617 | 0.002529 | 100% | 100% | 109 | 13 | 89 | 35.5 | 5.3 |
| 64 | 0.1 | 10 | 0.8122 | 0.000011 | 0.000036 | 0.000005 | 100% | 100% | 121 | 12 | 103 | 35.5 | 5.3 |
| 128 | 0.05 | 10 | 0.8061 | 0.009290 | 0.019328 | 0.005954 | 100% | 100% | 372 | 48 | 116 | 70.9 | 10.6 |
| 128 | 0.1 | 10 | 0.8135 | 0.000014 | 0.000044 | 0.000006 | 100% | 100% | 351 | 51 | 120 | 70.9 | 10.6 |
| 64 | 0.05 | 20 | 0.7918 | 0.008621 | 0.015608 | 0.005000 | 100% | 100% | 247 | 18 | 121 | 35.5 | 5.3 |
| **128** | **0.05** | **20** | **0.7912** | **0.015014** | **0.026603** | **0.009905** | **100%** | **100%** | **768** | **107** | **137** | **70.9** | **10.6** |

In every run 0.10% of validation rows (3,042) have no forecast and are not in RMSE.
All 8 runs ended with status `ok`. Raw data: [raw_measurements.csv](results/raw_measurements.csv),
[train_log.txt](results/train_log.txt).

- `fit` is training, `transform` is the forecast for all validation rows together with
  RMSE, and `top 10` is building the lists.
- Factor size = number of users (or movies) × rank × 4 bytes, because Spark stores
  factors as float32. There are 138,493 user and 20,668 movie factors.
- Each time was measured once on a laptop with 8 GB of RAM, `local[6]` and a 3 GB heap
  ([environment.json](results/environment.json)). Small differences between times mean nothing.
- I restarted the series once with a smaller heap and more frequent checkpoints, because
  temporary files were filling the disk. The grid and the choice rule stayed the same.

**Choice.** The rule was: among runs within 2% of the best P@10 and the best list coverage,
take the fastest. Coverage is 100% everywhere. The winner has P@10 0.0150, and the next run has
0.0093, which is 38% lower. Nothing else is within 2%, so `rank=128, regParam=0.05, maxIter=20`
is chosen even though it is the slowest (768 s). It was saved to
[best_config.json](results/best_config.json) before the test part was used.

## 3. First 10 recommendations

1. `recommendForAllUsers(100)` gives 100 candidates per user.
2. Movies from the user's training part are removed with `left_anti` join.
3. Candidates are sorted by `score` from high to low, then by `movieId`. The second key
   gives a fixed order for equal scores.
4. The first 10 stay. The result is [top10.parquet](results/top10.parquet) with `userId`, `movieId`,
   `rank`, `score`.

Users with fewer than 10 movies: 0. Users without a list: 0. Seen movies in the lists: 0
(checked on the full data in `evaluate.py`). I built all lists twice with the saved model and
got the same movies in the same order.

All 14 tests pass ([tests.txt](results/tests.txt)). The four required ones are
`test_seen_movies_are_not_recommended`, `test_rank_goes_from_1_to_10_without_repeats`,
`test_second_run_gives_the_same_order` and `test_unknown_user_gets_the_fallback_list`.

## 4. Metrics on the test part

`U` is all 138,493 users who have test rows. `U⁺` is the 134,000 users with at least one
relevant test movie. `Rec` is the user's list, `Rel` is the user's relevant test movies.

```text
RMSE = sqrt( sum (r - r̂)² / n )      MAE = sum |r - r̂| / n      n = test rows with a forecast

P@10   = average over U  of  |Rec ∩ Rel| / 10
R@10   = average over U⁺ of  |Rec ∩ Rel| / |Rel|
AP@10  = sum over hits of (hits up to this rank / rank) / min(|Rel|, 10)
MAP@10 = average over U⁺ of AP@10
```

A user without a list would get 0 in all metrics. **4,493 users** have no relevant test movie.
They are not in R@10 and MAP@10, but they stay in P@10 with value 0.

| Rating forecast | Value |
|---|---:|
| Test rows | 3,065,347 |
| Rows with a forecast | 3,055,865 |
| Rows dropped by `coldStartStrategy` | 9,482 (0.31%) |
| RMSE | 0.8230 |
| MAE | 0.6340 |

The 9,482 dropped rows are exactly the test rows with cold movies from section 1.

| Coverage | Formula | ALS | Popularity | ALS + fallback |
|---|---|---:|---:|---:|
| Users | users with at least 1 movie / U | 138,493 / 138,493 | 138,493 / 138,493 | 138,493 / 138,493 |
| Lists | users with exactly 10 movies / U | 138,493 / 138,493 | 138,493 / 138,493 | 138,493 / 138,493 |
| Catalog | different movies in all lists / movies in `movies.csv` | 8,265 / 27,278 | 313 / 27,278 | 8,265 / 27,278 |

A missing list would stay in the denominator and lower the first two values.
Sources: [metrics.json](results/metrics.json), [coverage.json](results/coverage.json).

## 5. Popularity and cold start

Popularity uses only the training part. Movies with at least 20 ratings are sorted by the number of
ratings, then by `avg_rating`, then by `movieId`. Movies the user has seen are removed. For example,
the list of user 1 starts with Forrest Gump (second in the [common top](results/popular_top20.csv)),
because this user has already rated Pulp Fiction.

ALS + fallback keeps the ALS movies in their order and adds popular movies after them, without
repeats and seen movies. A new user gets 10 popular movies.

| Method | P@10 | R@10 | MAP@10 | User coverage | List coverage | Catalog coverage | Time of first 10, s |
|---|---:|---:|---:|---:|---:|---:|---:|
| ALS | 0.0127 | 0.0204 | 0.0075 | 100% | 100% | 30.3% | 81 |
| Popularity | **0.0374** | **0.0536** | **0.0263** | 100% | 100% | 1.1% | 88 |
| ALS + fallback | 0.0127 | 0.0204 | 0.0075 | 100% | 100% | 30.3% | 171 |

All methods use the same test users. The time is for all users and does not include ALS training.
For ALS + fallback it is the sum of both lists and the merge.

ALS and ALS + fallback are equal because every test user already has 10 ALS movies, so there is
nothing to add. The fallback matters for new users.

**Quality by group**

| Group | Training ratings | Users | Method | P@10 | R@10 | MAP@10 |
|---|---|---:|---|---:|---:|---:|
| Enough history | 20 or more | 114,471 | ALS | 0.0137 | 0.0183 | 0.0069 |
| | | | Popularity | 0.0406 | 0.0465 | 0.0248 |
| | | | ALS + fallback | 0.0137 | 0.0183 | 0.0069 |
| Rare history | 1–19 | 24,022 | ALS | 0.0081 | 0.0314 | 0.0109 |
| | | | Popularity | 0.0223 | 0.0904 | 0.0339 |
| | | | ALS + fallback | 0.0081 | 0.0314 | 0.0109 |
| Cold start | 0 | 0 | all | n/a | n/a | n/a |

The cold group is empty in this data, so it has no metrics. R@10 is higher for rare users because
they have only 3–5 test ratings, so one hit is a large share of their relevant movies.

**Examples** ([examples.csv](results/examples.csv))

| Place | New user (id 0) | User 36, 14 training ratings: ALS | User 36, ALS list cut to 4 by hand and filled |
|---:|---|---|---|
| 1 | Pulp Fiction | Crazy Stone | Crazy Stone |
| 2 | Forrest Gump | Gladiator (2000) | Gladiator (2000) |
| 3 | Shawshank Redemption | The Rock | The Rock |
| 4 | Silence of the Lambs | Braveheart | Braveheart |
| 5 | Jurassic Park | Deathstalker II | Pulp Fiction *(popular)* |
| 6 | Star Wars IV | Gladiator (1992) | Forrest Gump *(popular)* |
| 7 | Braveheart | The Fugitive | Shawshank Redemption *(popular)* |
| 8 | The Matrix | Shawshank Redemption | Silence of the Lambs *(popular)* |
| 9 | Terminator 2 | Independence Day | Jurassic Park *(popular)* |
| 10 | The Fugitive | The Bourne Ultimatum | Star Wars IV *(popular)* |

There are no short ALS lists in the real results, so the last column is a demonstration.

## 6. Conclusions and limits

**1. How does rank affect quality, time and factor size?** See the table in section 2,
rows with `regParam=0.05, maxIter=10`. From rank 32 to 64 to 128, P@10 grows from 0.0012 to 0.0045
to 0.0093. Training time grows from 47 to 109 to 372 s. Factors grow in proportion to the rank: 20, 41
and 82 MB. RMSE gets slightly worse, from 0.8024 to 0.8061. With `regParam=0.1` the rank does not
help: P@10 is about 0.00001 for all three ranks.

**2. Why can the best configuration by RMSE lose by P@10?** RMSE looks only at movies that the user
really rated. P@10 depends on the order of all unseen movies. With 10 iterations, rank 32 has the best
RMSE (0.8024), but rank 128 has 7.6 times higher P@10 with a worse RMSE (0.8061). In the full table the
winner is first in both metrics, so the conflict is visible only among the 10-iteration runs.
The comparison with popularity shows the reason. In the ALS lists, 53% of places are taken by movies with
fewer than 20 training ratings, and the median movie has 15 ratings. In the popularity lists the
median is 42,284 ([metrics.json](results/metrics.json)). A high forecast for such a rare movie is
unreliable, and few users watch it later. RMSE almost does not notice this.

**3. How does a split by time change the result compared with a random one?** I did not run a random
split, so its effect in numbers is **not measured**. My split shows that the further the part is from
training, the harder it is. From valid to test, RMSE goes from 0.791 to 0.823, P@10 from 0.0150 to 0.0127,
and the share of cold movies from 10.9% to 21.2%. A random split would put later ratings of the same
user into training and hide this, so I would expect it to look too good.

**4. Which users and movies are not covered by ALS?** All 138,493 test users have a factor. A new user,
like user 0 in the examples, has none and gets only the fallback. For movies, 5,192 test movies (21.2%) have no
factor, which gives 9,482 dropped rows. In the whole catalog 6,610 of 27,278 movies have no factor.
Popularity does not help new movies either, because they have no training ratings.
They need another method, for example one based on genres.

**5. When is retraining needed?** Here the factors are computed once, so new ratings change nothing until the
next training. A new movie gets a factor only after retraining. For a new user, or for the 24,022
users with rare history, the user factor could be recomputed with fixed movie factors (one small
regression from the lecture). I did not implement this. The share of cold movies grows from 10.9% to 21.2%
between valid and test, so movie factors also get old and need regular full retraining.
One training takes 768 s here. Between trainings, popularity serves new users.

**Final choice.** For the first 10 places on this data I would use popularity: it wins in both non-empty groups and
needs no training. Its weak side is variety, since it shows only 313 movies while ALS shows 8,265.
ALS is useful for rating forecasts. The next thing to try is removing movies with few ratings
from the ALS candidates. I have not measured that.

**Limits**

- The split is by time inside each user, as the assignment asks. There is no common calendar date, so
  training can contain ratings of other users made later than a user's test ratings.
- Only training movies are removed from the lists. Movies rated in the validation part can still appear
  and cannot be test hits. They take 1.6% of places for ALS and 6.9% for popularity, so test P@10 is a bit lower for both.
- An unrated movie counts as a miss, although the user might like it.
- One seed, one data set, one laptop.

## Screenshots

| Screenshot | What it shows |
|---|---|
| [01 · Tests](results/screenshots/01_tests.png) | Live run: 14 tests passed on Java 21 |
| [02 · Split example](results/screenshots/02_split_example.png) | User 36: 14 train, 3 valid and 3 test ratings in time order |
| [03 · Split checks](results/screenshots/03_split_checks.png) | Same number of rows before and after, no common rows, no wrong order, cold start counts |
| [04 · ALS runs](results/screenshots/04_als_runs.png) | All 8 runs: validation quality, coverage, time and factor size |
| [05 · Best configuration](results/screenshots/05_best_config.png) | The chosen parameters, saved before the test metrics |
| [06 · Top 10](results/screenshots/06_top10.png) | Live read of `top10.parquet`: columns, one user, 138,493 users |
| [07 · Fallback](results/screenshots/07_fallback.png) | Full list for a new user, and a list cut to 4 by hand and filled to 10 |
| [08 · Final metrics](results/screenshots/08_final_metrics.png) | Test metrics of the three methods and the user groups |
| [09 · Coverage](results/screenshots/09_coverage.png) | ALS coverage counters, no seen movies in the lists |

Screenshots 02–05 and 07–09 show the saved result files of the full run.
