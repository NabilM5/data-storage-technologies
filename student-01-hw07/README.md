# Homework 7 — Recommender system with Spark ALS

The project trains Spark ALS on MovieLens 20M, builds the first 10 recommendations
for every user, and compares ALS with a popularity baseline. New users and short
lists are served by a popularity fallback. Results and conclusions are in
[report.md](report.md).

## What you need

- macOS or Linux, Python 3.11–3.13
- Java 17 or 21. Spark 4.0.1 did not start on Java 24
- about 8 GB of RAM and 12 GB of free disk. ALS writes several GB of temporary files

On macOS Java 21 can be installed and selected like this:

```bash
brew install openjdk@21
export JAVA_HOME=$(brew --prefix openjdk@21)/libexec/openjdk.jdk/Contents/Home
```

## Run everything

All commands are run from this folder, in this order.

```bash
# 1. Python packages
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Official data from GroupLens (190 MB)
mkdir -p data && cd data
curl -O https://files.grouplens.org/datasets/movielens/ml-20m.zip
curl https://files.grouplens.org/datasets/movielens/ml-20m.zip.md5   # compare the two MD5 lines
md5 ml-20m.zip                                                       # Linux: md5sum ml-20m.zip
unzip ml-20m.zip ml-20m/ratings.csv ml-20m/movies.csv ml-20m/README.txt
cd ..

# 3. Tests (about half a minute)
python -m pytest -q

# 4. Split by time and check the split
python -m src.prepare

# 5. Train 8 ALS configurations and choose one on the validation part (about 1 hour on an 8 GB M1)
python -m src.train_als

# 6. Build top 10 lists: ALS, popularity, ALS + fallback
python -m src.recommend

# 7. Open the test part and print the final tables
python -m src.evaluate
```

The last command prints the final comparison table and saves it to
`results/comparison.csv`.

## Files

| File | What it does |
|---|---|
| [configs/als.yaml](configs/als.yaml) | All parameters: split, ALS grid, choice rule, popularity threshold, user groups |
| [src/common.py](src/common.py) | Paths, config, Spark session |
| [src/prepare.py](src/prepare.py) | 70/15/15 split by time inside each user, checks, cold start counts |
| [src/train_als.py](src/train_als.py) | Trains the grid, saves every run, chooses the configuration |
| [src/recommend.py](src/recommend.py) | Top 10 from ALS, popularity, fallback |
| [src/evaluate.py](src/evaluate.py) | RMSE, MAE, P@10, R@10, MAP@10, coverage, user groups |
| [tests/test_recommender.py](tests/test_recommender.py) | 14 tests on small data |

## Evidence

| Result | What is inside |
|---|---|
| `results/split_profile.json`, `split_example.csv` | Sizes of the parts, checks, cold start, the split of one user |
| `results/raw_measurements.csv`, `train_log.txt` | Every ALS run: parameters, time, quality, coverage, factor size |
| `results/best_config.json` | The chosen configuration, saved before the test part was opened |
| `results/top10.parquet` | ALS lists: `userId`, `movieId`, `rank`, `score` |
| `results/top10_popular.parquet`, `top10_with_fallback.parquet` | Lists of the other two methods. `score` is empty for movies that came from popularity |
| `results/metrics.json`, `coverage.json` | Test metrics and all counters for coverage |
| `results/comparison.csv`, `groups.csv` | Final tables |
| `results/examples.csv`, `popular_top20.csv` | Lists of several users with movie titles |
| `results/top10_seconds.json` | Time of building the lists for each method |
| `results/environment.json`, `tests.txt`, `evaluate_log.txt` | Versions, Spark settings, output of the tests and of the last step |

### Screenshots

These images document the submitted run on all 20 million ratings.

| Evidence | What it shows |
|---|---|
| [01 · Tests](results/screenshots/01_tests.png) | All 14 tests passed on Java 21 |
| [02 · Split example](results/screenshots/02_split_example.png) | User 36 has 14 train, 3 valid and 3 test ratings in time order |
| [03 · Split checks](results/screenshots/03_split_checks.png) | 20,000,263 rows before and after the split, 0 common rows, 0 users with wrong time order |
| [04 · ALS runs](results/screenshots/04_als_runs.png) | All 8 runs finished. Validation P@10 is from 0.000009 to 0.0150, fit time from 47 to 768 seconds |
| [05 · Best configuration](results/screenshots/05_best_config.png) | Rank 128, regParam 0.05, 20 iterations. The file was saved before the test metrics |
| [06 · Top 10](results/screenshots/06_top10.png) | `top10.parquet` has 1,384,930 rows, 10 movies for each of 138,493 users |
| [07 · Fallback](results/screenshots/07_fallback.png) | A new user gets 10 popular movies. A list cut to 4 by hand is filled to 10 |
| [08 · Final metrics](results/screenshots/08_final_metrics.png) | Test RMSE 0.8230. P@10 is 0.0127 for ALS and 0.0374 for popularity |
| [09 · Coverage](results/screenshots/09_coverage.png) | ALS shows 8,265 of 27,278 movies (30.3%), with 0 seen movies in the lists |

Screenshots 01 and 06 are live commands. The others show the saved result files.

## Data and license

MovieLens 20M: 20,000,263 ratings of 138,493 users, made by GroupLens.
The original README with the license is saved in
[docs/ml-20m-README.txt](docs/ml-20m-README.txt). In short: research use is allowed,
commercial use and redistribution need permission, and the source must be cited.
For this reason the `data/` folder is not in the repository.

> F. Maxwell Harper and Joseph A. Konstan. 2015. The MovieLens Datasets: History and
> Context. ACM Transactions on Interactive Intelligent Systems 5, 4, Article 19.
> https://doi.org/10.1145/2827872
