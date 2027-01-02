INSERT INTO {target_table} (
    event_id, event_time, event_type, product_id, category_id,
    category_code, brand, price, user_id, user_session, event_date
)
SELECT
    event_id, event_time, event_type, product_id, category_id,
    category_code, brand, price, user_id, user_session,
    CAST(event_time AS DATE)
FROM {staging_table};
