-- Reusable lazy relation: one row per item in a completed or shipped order.
-- No revenue from pending/cancelled orders. Discounts apply to the whole line.
WITH line_totals AS (
    SELECT order_id, product_id, quantity,
           quantity * unit_price_cents - discount_cents AS net_cents
    FROM order_items
)
SELECT o.order_id, o.order_date, o.customer_id,
       c.customer_name, c.region, c.segment,
       p.product_id, p.product_name, p.category,
       i.quantity, i.net_cents
FROM line_totals AS i
INNER JOIN orders AS o ON i.order_id = o.order_id
INNER JOIN customers AS c ON o.customer_id = c.customer_id
INNER JOIN products AS p ON i.product_id = p.product_id
WHERE o.status IN ('completed', 'shipped')
