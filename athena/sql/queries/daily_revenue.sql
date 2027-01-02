SELECT
    event_date,
    COUNT(*) AS purchase_events,
    SUM(price) AS revenue,
    AVG(price) AS average_purchase_price
FROM {database}.{table}
WHERE {event_date_filter}
  AND event_type = 'purchase'
GROUP BY event_date
ORDER BY event_date;
