-- GROUP BY, COUNT(DISTINCT), HAVING, and numeric expressions.
SELECT region, segment,
       COUNT(DISTINCT order_id) AS paid_orders,
       SUM(quantity) AS units,
       SUM(net_cents) AS revenue_cents,
       ROUND(SUM(net_cents) / 100.0, 2) AS revenue_dollars
FROM sales
GROUP BY region, segment
HAVING SUM(net_cents) > 0
ORDER BY revenue_cents DESC, region, segment
