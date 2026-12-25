\if :{?as_of}
\else
\set as_of 2026-10-01
\endif

WITH snapshot AS (
    SELECT as_of, run_id, data_version, model_version, scaling
    FROM mart.snapshots
    WHERE as_of = :'as_of'::date
), selected_segments AS (
    SELECT s.k, s.segment_id, s.customers AS recorded_size,
           count(c.customer_id) AS mart_customers
    FROM snapshot
    JOIN mart.model_metrics m USING (as_of)
    JOIN mart.cluster_sizes s USING (as_of, k)
    LEFT JOIN mart.customer_segments c USING (as_of, k, segment_id)
    WHERE m.selected
    GROUP BY s.k, s.segment_id, s.customers
)
SELECT jsonb_pretty(jsonb_build_object(
    'snapshot', to_jsonb(s),
    'models', (
        SELECT jsonb_agg(to_jsonb(m) - 'as_of' ORDER BY m.k)
        FROM mart.model_metrics m
        WHERE m.as_of = s.as_of
    ),
    'selected_segment_counts', (
        SELECT jsonb_agg(to_jsonb(c) ORDER BY c.segment_id)
        FROM selected_segments c
    )
)) AS verification
FROM snapshot s;
