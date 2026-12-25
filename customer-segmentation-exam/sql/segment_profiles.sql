\if :{?as_of}
\else
\set as_of 2026-10-01
\endif

SELECT k, segment_id, count(*) AS customers,
       round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS customer_pct,
       round(avg(recency), 2) AS avg_recency_days,
       round(avg(frequency), 2) AS avg_frequency,
       round(avg(monetary), 2) AS avg_monetary_rub,
       round(sum(monetary)::numeric / sum(frequency), 2) AS avg_order_value_rub
FROM mart.customer_segments
WHERE as_of = :'as_of'::date
GROUP BY k, segment_id ORDER BY segment_id;
