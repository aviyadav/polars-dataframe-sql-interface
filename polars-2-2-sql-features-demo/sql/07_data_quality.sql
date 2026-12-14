-- UNION ALL combines metrics from different tables into one result.
SELECT 'customers_missing_email' AS metric, COUNT(*) AS row_count
FROM customers WHERE email IS NULL
UNION ALL
SELECT 'orders_excluded_from_revenue' AS metric, COUNT(*) AS row_count
FROM orders WHERE status NOT IN ('completed', 'shipped')
UNION ALL
SELECT 'paid_line_items' AS metric, COUNT(*) AS row_count FROM sales
ORDER BY metric
