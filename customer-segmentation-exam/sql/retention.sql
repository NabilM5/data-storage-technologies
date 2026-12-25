\if :{?as_of}
\else
\set as_of 2026-10-01
\endif

SELECT k, segment_id, count(*) AS customers,
       count(*) FILTER (WHERE october_orders > 0) AS returning_customers,
       round(100.0 * count(*) FILTER (WHERE october_orders > 0) / count(*), 2) AS retention_pct,
       sum(october_revenue) AS october_revenue_rub,
       round(sum(october_revenue)::numeric / count(*), 2) AS october_revenue_per_customer_rub
FROM mart.customer_segments
WHERE as_of = :'as_of'::date
GROUP BY k, segment_id ORDER BY segment_id;
