\if :{?as_of}
\else
\set as_of 2026-10-01
\endif

-- Copy the selected slice and preserve the baseline key. Session-local DDL
-- keeps the published mart available during the experiment.
CREATE TEMP TABLE bench AS
SELECT * FROM mart.customer_segments WHERE as_of = :'as_of'::date;
ALTER TABLE bench ADD PRIMARY KEY (as_of, customer_id);
VACUUM (ANALYZE) bench;

SELECT segment_id AS segment FROM bench
GROUP BY segment_id ORDER BY count(*), segment_id LIMIT 1 \gset
CREATE TEMP VIEW benchmark_query AS
SELECT count(*) AS customers, count(*) FILTER (WHERE october_orders > 0) AS returning,
       sum(october_revenue) AS revenue
FROM bench WHERE as_of = :'as_of'::date AND segment_id = :segment;

\echo before_index_warmup
SELECT * FROM benchmark_query;
CREATE TEMP TABLE baseline_answer AS SELECT * FROM benchmark_query;
\echo before_index_1
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;
\echo before_index_2
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;
\echo before_index_3
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;

CREATE INDEX bench_cover ON bench (as_of, segment_id) INCLUDE (october_orders, october_revenue);
ANALYZE bench;

\echo after_index_warmup
SELECT * FROM benchmark_query;
SELECT NOT EXISTS (
    (SELECT * FROM baseline_answer EXCEPT SELECT * FROM benchmark_query)
    UNION ALL
    (SELECT * FROM benchmark_query EXCEPT SELECT * FROM baseline_answer)
) AS answers_equal, :segment AS benchmark_segment;
\echo after_index_1
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;
\echo after_index_2
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;
\echo after_index_3
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM benchmark_query;
