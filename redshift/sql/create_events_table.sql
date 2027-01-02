CREATE TABLE IF NOT EXISTS {target_table} (
    event_id       VARCHAR(64) NOT NULL,
    event_time     TIMESTAMP NOT NULL,
    event_type     VARCHAR(32) NOT NULL,
    product_id     BIGINT NOT NULL,
    category_id    BIGINT NOT NULL,
    category_code  VARCHAR(256),
    brand          VARCHAR(128),
    price          DECIMAL(18, 2) NOT NULL,
    user_id        BIGINT NOT NULL,
    user_session   VARCHAR(128),
    event_date     DATE NOT NULL
)
DISTSTYLE AUTO
SORTKEY (event_date, event_time);
