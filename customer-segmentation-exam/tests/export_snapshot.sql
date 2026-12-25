WITH snapshot AS (
    SELECT as_of, data_version, model_version, scaling FROM mart.snapshots WHERE as_of = DATE '2026-10-01'
)
SELECT jsonb_build_object(
    'snapshot', (SELECT to_jsonb(s) FROM snapshot s),
    'customers', (SELECT jsonb_agg(to_jsonb(c) - 'as_of' ORDER BY c.customer_id)
                  FROM mart.customer_segments c JOIN snapshot USING (as_of)),
    'models', (SELECT jsonb_agg(to_jsonb(m) - 'as_of' ORDER BY m.k)
               FROM mart.model_metrics m JOIN snapshot USING (as_of)),
    'sizes', (SELECT jsonb_agg(to_jsonb(s) - 'as_of' ORDER BY s.k, s.segment_id)
              FROM mart.cluster_sizes s JOIN snapshot USING (as_of))
);
