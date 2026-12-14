-- LEFT JOIN retains customers without paid orders; COALESCE handles nulls.
WITH spend AS (
    SELECT customer_id, COUNT(DISTINCT order_id) AS paid_orders,
           SUM(net_cents) AS revenue_cents
    FROM sales
    GROUP BY customer_id
)
SELECT c.customer_id, c.customer_name, LOWER(c.region) AS region,
       COALESCE(c.email, 'not-provided') AS contact,
       COALESCE(s.paid_orders, 0) AS paid_orders,
       COALESCE(s.revenue_cents, 0) AS revenue_cents,
       CASE
           WHEN s.customer_id IS NULL THEN 'No paid orders'
           WHEN s.revenue_cents >= 1000000 THEN 'VIP'
           ELSE 'Regular'
       END AS customer_tier
FROM customers AS c
LEFT JOIN spend AS s ON c.customer_id = s.customer_id
ORDER BY revenue_cents DESC, c.customer_id
