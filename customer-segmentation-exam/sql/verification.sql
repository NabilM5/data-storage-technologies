\if :{?as_of}
\else
\set as_of 2026-10-01
\endif

SELECT as_of, run_id, data_version, model_version, scaling
FROM mart.snapshots WHERE as_of = :'as_of'::date;

SELECT k, parameters, sse, silhouette, selected
FROM mart.model_metrics WHERE as_of = :'as_of'::date ORDER BY k;

SELECT s.k, s.segment_id, s.customers AS recorded_size, count(c.customer_id) AS mart_customers
FROM mart.cluster_sizes s
JOIN mart.model_metrics m USING (as_of, k)
LEFT JOIN mart.customer_segments c USING (as_of, k, segment_id)
WHERE s.as_of = :'as_of'::date AND m.selected
GROUP BY s.k, s.segment_id, s.customers ORDER BY s.segment_id;

SELECT k, segment_id, customers FROM mart.cluster_sizes
WHERE as_of = :'as_of'::date ORDER BY k, segment_id;

SELECT count(*) AS customers, count(DISTINCT customer_id) AS distinct_customers,
       sum(monetary) AS training_revenue, sum(october_orders) AS october_orders,
       sum(october_revenue) AS october_revenue
FROM mart.customer_segments WHERE as_of = :'as_of'::date;
