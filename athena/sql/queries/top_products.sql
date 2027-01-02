SELECT
    product_id,
    category_code,
    brand,
    COUNT(*) AS purchase_events,
    SUM(price) AS revenue
FROM {database}.{table}
WHERE {event_date_filter}
  AND event_type = 'purchase'
GROUP BY product_id, category_code, brand
ORDER BY revenue DESC
LIMIT 20;
