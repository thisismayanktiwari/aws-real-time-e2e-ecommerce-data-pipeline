CREATE TEMP TABLE {staging_table} (
    event_id       VARCHAR(64),
    event_time     TIMESTAMP,
    event_type     VARCHAR(32),
    product_id     BIGINT,
    category_id    BIGINT,
    category_code  VARCHAR(256),
    brand          VARCHAR(128),
    price          DECIMAL(18, 2),
    user_id        BIGINT,
    user_session   VARCHAR(128)
);
