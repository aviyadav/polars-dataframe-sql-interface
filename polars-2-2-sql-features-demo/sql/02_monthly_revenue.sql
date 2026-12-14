-- CTE and date functions. Only months with paid orders appear.
WITH monthly AS (
    SELECT CAST(DATE_TRUNC('month', order_date) AS DATE) AS month,
           COUNT(DISTINCT order_id) AS paid_orders,
           SUM(net_cents) AS revenue_cents
    FROM sales
    GROUP BY month
)
SELECT month, EXTRACT(YEAR FROM month) AS year, paid_orders,
       revenue_cents,
       ROUND(revenue_cents / (100.0 * paid_orders), 2) AS average_order_dollars
FROM monthly
ORDER BY month
