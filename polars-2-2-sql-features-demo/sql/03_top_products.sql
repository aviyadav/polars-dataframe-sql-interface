-- Window functions: deterministic top three products within each category.
WITH product_sales AS (
    SELECT category, product_id, product_name, SUM(net_cents) AS revenue_cents
    FROM sales
    GROUP BY category, product_id, product_name
), ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY category ORDER BY revenue_cents DESC, product_id
           ) AS category_rank,
           SUM(revenue_cents) OVER (PARTITION BY category) AS category_total_cents
    FROM product_sales
)
SELECT category, product_id, product_name, category_rank, revenue_cents,
       ROUND(100.0 * revenue_cents / category_total_cents, 2) AS category_share_pct
FROM ranked
WHERE category_rank <= 3
ORDER BY category, category_rank
