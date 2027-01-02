SELECT event_date, event_type, COUNT(*) AS event_count
FROM {database}.{table}
WHERE {event_date_filter}
GROUP BY event_date, event_type
ORDER BY event_date, event_type;
