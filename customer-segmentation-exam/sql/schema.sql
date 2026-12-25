CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.runs (
    run_id text PRIMARY KEY, as_of date NOT NULL, data_version text NOT NULL,
    raw_rows integer NOT NULL, ods_rows integer, exact_duplicates integer
);
CREATE TABLE IF NOT EXISTS audit.checks (
    run_id text REFERENCES audit.runs, rule text, violations bigint NOT NULL CHECK (violations >= 0),
    PRIMARY KEY (run_id, rule)
);
CREATE TABLE IF NOT EXISTS raw.orders (
    run_id text REFERENCES audit.runs, row_number integer, fields jsonb NOT NULL,
    PRIMARY KEY (run_id, row_number)
);
CREATE TABLE IF NOT EXISTS ods.orders (
    run_id text REFERENCES audit.runs, order_id bigint, customer_id bigint NOT NULL,
    order_date date NOT NULL, amount_rub bigint NOT NULL CHECK (amount_rub > 0),
    status text NOT NULL CHECK (status IN ('paid','cancelled')),
    PRIMARY KEY (run_id, order_id)
);
CREATE TABLE IF NOT EXISTS dds.customers (
    run_id text REFERENCES audit.runs, customer_id bigint,
    PRIMARY KEY (run_id, customer_id)
);
CREATE TABLE IF NOT EXISTS dds.orders (
    run_id text, order_id bigint, customer_id bigint NOT NULL,
    order_date date NOT NULL, amount_rub bigint NOT NULL, status text NOT NULL,
    PRIMARY KEY (run_id, order_id),
    FOREIGN KEY (run_id, customer_id) REFERENCES dds.customers
);
CREATE TABLE IF NOT EXISTS staging.rfm_features (
    run_id text REFERENCES audit.runs, customer_id bigint, recency integer NOT NULL,
    frequency bigint NOT NULL, monetary bigint NOT NULL,
    PRIMARY KEY (run_id, customer_id)
);

CREATE TABLE IF NOT EXISTS mart.snapshots (
    as_of date PRIMARY KEY, run_id text NOT NULL REFERENCES audit.runs,
    data_version text NOT NULL, model_version text NOT NULL, scaling jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS mart.model_metrics (
    as_of date REFERENCES mart.snapshots, k integer CHECK (k IN (2,4)),
    parameters jsonb NOT NULL, sse double precision NOT NULL CHECK (sse >= 0),
    silhouette double precision NOT NULL CHECK (silhouette BETWEEN -1 AND 1),
    selected boolean NOT NULL,
    PRIMARY KEY (as_of, k)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_selected_model ON mart.model_metrics (as_of) WHERE selected;
CREATE TABLE IF NOT EXISTS mart.cluster_sizes (
    as_of date, k integer, segment_id integer CHECK (segment_id >= 0 AND segment_id < k),
    customers bigint NOT NULL CHECK (customers > 0),
    PRIMARY KEY (as_of, k, segment_id),
    FOREIGN KEY (as_of, k) REFERENCES mart.model_metrics
);
CREATE TABLE IF NOT EXISTS mart.customer_segments (
    as_of date, customer_id bigint, k integer NOT NULL, segment_id integer NOT NULL,
    recency integer NOT NULL CHECK (recency > 0), frequency bigint NOT NULL CHECK (frequency > 0),
    monetary bigint NOT NULL CHECK (monetary > 0),
    october_orders bigint NOT NULL CHECK (october_orders >= 0),
    october_revenue bigint NOT NULL CHECK (october_revenue >= 0),
    PRIMARY KEY (as_of, customer_id),
    FOREIGN KEY (as_of, k, segment_id) REFERENCES mart.cluster_sizes
);
