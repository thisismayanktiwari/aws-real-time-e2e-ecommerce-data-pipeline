CREATE EXTERNAL TABLE IF NOT EXISTS {database}.{table} (
    event_id       string,
    event_time     timestamp,
    event_type     string,
    product_id     bigint,
    category_id    bigint,
    category_code  string,
    brand          string,
    price          decimal(18, 2),
    user_id        bigint,
    user_session   string
)
PARTITIONED BY (event_date date)
STORED AS PARQUET
LOCATION {silver_path};
