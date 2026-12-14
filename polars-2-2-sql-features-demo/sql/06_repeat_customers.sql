-- INTERSECT deduplicates customers with paid orders in BOTH half-years.
SELECT customer_id FROM sales WHERE order_date < DATE '2025-07-01'
INTERSECT
SELECT customer_id FROM sales WHERE order_date >= DATE '2025-07-01'
ORDER BY customer_id
