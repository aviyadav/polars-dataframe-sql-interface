-- An uncorrelated scalar subquery compares each paid order with the average.
WITH order_totals AS (
    SELECT order_id, customer_id, SUM(net_cents) AS order_total_cents
    FROM sales
    GROUP BY order_id, customer_id
)
SELECT order_id, customer_id, order_total_cents
FROM order_totals
WHERE order_total_cents > (SELECT AVG(order_total_cents) FROM order_totals)
ORDER BY order_total_cents DESC, order_id
