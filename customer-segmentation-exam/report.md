# Customer segmentation exam report

## Warehouse and orchestration

```mermaid
flowchart LR
    CSV[Official orders.csv] --> R[Raw file records]
    R --> O[ODS validated unique orders]
    O --> D[DDS customers and orders]
    D --> F[PySpark paid-order RFM]
    F --> K[Standardized vectors and k = 2 and 4]
    K --> G[October outcomes and quality checks]
    G --> M[Transactional PostgreSQL marts]
    M --> S[SQL segment profiles and retention]
    R --> A[Audit counters]
    G --> A
```

| Dataset | Meaning of one row | Key |
|---|---|---|
| `raw.orders` | A CSV record including its original field text | `run_id, row_number` |
| `ods.orders` | One validated order after exact duplicate removal | `run_id, order_id` |
| `dds.customers` | A customer present in the cleaned input | `run_id, customer_id` |
| `dds.orders` | A cleaned order linked to its DDS customer | `run_id, order_id` |
| `staging.rfm_features` | A customer with a paid order in the training window | `run_id, customer_id` |
| `mart.snapshots` | A successful slice with input SHA-256, version, and scaling parameters | `as_of` |
| `mart.customer_segments` | A cohort member with the selected model's label, RFM, and October behavior | `as_of, customer_id` |
| `mart.model_metrics` | One fitted model's parameters, metrics, and selection flag | `as_of, k` |
| `mart.cluster_sizes` | One fitted model's segment and membership count | `as_of, k, segment_id` |
| `audit.runs` and `audit.checks` | Source metadata and per-rule counts | `run_id` and `run_id, rule` |

Raw retains source order and duplicates for inspection. ODS provides a unique
order grain. DDS separates customers and orders to enforce the relationship.
The official CSV has 42,878 data records. Removing 100 exact duplicates yields
42,778 ODS orders.
The mart records both models and the selected membership at one date. PostgreSQL
replaces the slice in one transaction after the audit checks pass. Versioning
uses the source file's SHA-256 plus the model version `spark-rfm-v1`.

## RFM and experiment

The DAG derives `[2026-07-03, 2026-10-01)` and
`[2026-10-01, 2026-11-01)` from `as_of=2026-10-01`. The training cohort
includes every customer with a paid order in the first window. Spark computes
days since last paid order, count of paid orders, and paid revenue in RUB.
Standardization subtracts the mean and divides by the sample standard
deviation. Both runs of K-means use the same cached training vectors, four
customer-hash partitions, and customer-ID order within each partition.
The models use seed 42, at most 30 iterations, k-means|| initialization,
and Euclidean distance. Spark evaluates silhouette with squared Euclidean
distance. Selection maximizes unrounded silhouette and chooses k = 2 on a tie.
SSE measures within-cluster dispersion and generally drops as the model gains
more centers. Silhouette also accounts for separation from other clusters.

October paid orders and revenue are joined after model selection. Members
without a paid October order receive two zeros. The retention and revenue
denominators include every customer assigned to the segment.

## Model results

The `2026-10-01` slice contained 4,952 unique cohort members and
58,258,347 RUB in paid training revenue. Sample scaling parameters were
calculated across those customers. [Airflow and verification SQL](evidence/run_01_success/airflow_and_verification.txt)

| Feature | Mean | Sample standard deviation |
|---|---:|---:|
| Recency in days | 22.135097 | 21.464266 |
| Frequency in orders | 6.487884 | 4.654044 |
| Monetary in RUB | 11,764.609653 | 10,225.164045 |

| k | Cluster sizes in segment ID order | SSE | Silhouette |
|---:|---|---:|---:|
| **2** | 3,463 / 1,489 | 6,725.401858 | **0.670434302484** |
| 4 | 784 / 1,692 / 1,594 / 882 | 2,605.766487 | 0.602474825285 |

The baseline wins under the silhouette rule. Adding two centers reduced
within-cluster error by about 61% and lowered the average squared-Euclidean
silhouette by about 0.068.

## SQL profiles and October outcomes

| Segment | Customers | Share | Avg. R days | Avg. F | Avg. M RUB | Avg. order RUB |
|---|---:|---:|---:|---:|---:|---:|
| 0 · Occasional buyers | 3,463 | 69.93% | 29.35 | 4.01 | 6,079.44 | 1,516.36 |
| 1 · Recent frequent buyers | 1,489 | 30.07% | 5.36 | 12.25 | 24,986.74 | 2,039.31 |

[Segment profile query results](evidence/run_01_success/segment_profiles.txt)

| Segment | Returning | Retention | Total October RUB | October RUB per customer |
|---|---:|---:|---:|---:|
| 0 · Occasional buyers | 1,219 | 35.20% | 4,574,314 | 1,320.91 |
| 1 · Recent frequent buyers | 1,015 | 68.17% | 4,644,574 | 3,119.26 |

Recent frequent buyers lead in both measures. Their retention is 32.97
percentage points higher and they generate 2.36 times the October revenue
per customer. Occasional buyers have the larger group that did not return,
with 2,244 customers and 35.20% observed retention. Test a reactivation
campaign in this segment with a randomized holdout. Compare paid return rate
and incremental revenue per eligible customer after deducting incentive cost.
The October comparison measures purchasing behavior prior to any campaign,
so campaign lift and profitability require a controlled test. [October SQL results](evidence/run_01_success/retention.txt)

## Control runs

These three Airflow runs and the SQL measurements came from the same clean
Docker Compose project on macOS on 2026-12-25.

| Run ID | Airflow state |
|---|---|
| `exam_20261225T143220_21230_success` | Success |
| `exam_20261225T143220_21230_repeat` | Success |
| `exam_20261225T143220_21230_failure` | Expected failure at `validate_ods` |

[Three run states](evidence/screenshots/00_run_summary.png)

The first run published 4,952 customer rows and both models. An independent
standard-library CSV pass reproduced R, F, M, October paid orders, and
October revenue for customers 1, 3 and 5. Customers 1 and 3 each had zero
October orders and zero October revenue. [Independent CSV calculations](evidence/run_01_success/independent_customers.csv)

The repeat published the same 4,952 keys and customer values. The verifier
matched selected clusters by complete customer membership to allow label
permutation. The observed mapping was 0 to 0 and 1 to 1. Model parameters,
selection flags, and cluster-size multisets matched. SSE, silhouette, and
scaling were compared at relative and absolute tolerances of `1e-8` to
allow for floating-point reduction order. [Repeat comparison](evidence/run_02_repeat/comparison.txt)

The failure run appended the first order with its amount changed from
1,300 to 1,301 RUB. The Raw layer kept all 42,879 records. ODS validation
reported one conflicting order ID (**26774**) and the publication task was
marked `upstream_failed`. The published customer rows, model metrics, cluster
sizes, scaling, and data version matched the repeat run exactly. [Failure logs](evidence/run_03_failure/airflow_and_verification.txt) · [Exact comparison](evidence/run_03_failure/comparison.txt)

## PostgreSQL index experiment

The benchmark used a temporary copy of the 4,952-row mart slice with its
baseline date-and-customer primary key. The query summarized segment 1 for
the October cutoff. The alternative added a covering index on
`(as_of, segment_id) INCLUDE (october_orders, october_revenue)`. The index was
expected to reduce the number of blocks touched by supplying both the filter
columns and the values needed for aggregation. PostgreSQL used an index-only
scan with the date and segment in the index condition. Each variant had one
warm-up and three measured executions.

| Variant | Execution times in ms | Median in ms | Local blocks hit per execution |
|---|---|---:|---:|
| Sequential scan | 1.883, 0.717, 0.631 | 0.717 | 57 |
| Covering index-only scan | 0.279, 0.361, 0.316 | 0.316 | 10 |

Both variants reported **1,489 customers, 1,015 returners and 4,644,574 RUB**
in October revenue. The covering plans reported zero heap fetches. The
median execution time fell from 0.717 ms to 0.316 ms and local buffer hits fell
from 57 to 10 per execution. All measured runs reported zero local blocks read
from disk. These measurements describe one warmed local database and one
synthetic slice. The experiment leaves the examined mart
schema intact by using a session-local copy. [Execution plans](evidence/sql_experiment/plans.txt) · [Timings CSV](evidence/sql_experiment/timings.csv)

[Screenshots of the timings](evidence/screenshots/09_sql_performance.png) · [Answer equality](evidence/screenshots/10_sql_answers_equal.png)
