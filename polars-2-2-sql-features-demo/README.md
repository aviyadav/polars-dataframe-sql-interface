# Polars 2.2 SQL: runnable retail analytics

A working example pinned to **Polars 2.2.0**. Generate synthetic retail data,
query it with SQL, and export the results. **No pandas, NumPy, database server,
or external datasets are needed.** The demo uses only Polars and Python's
standard library; the existing project's other dependencies are not used.

These examples demonstrate SQL features **available in 2.2.0**, not a claim that
every feature was first introduced in that release. Polars documents its SQL
interface as unstable, so the exact version is pinned in `pyproject.toml` and
`uv.lock`.


## Quick start

From this directory, using [uv](https://docs.astral.sh/uv/):

```bash
uv sync --locked
uv run python sql_demo.py --generate
```

This generates four Parquet files under `data/`, runs seven reports, previews
the first ten rows of each, and writes **all** result rows to `results/*.csv`.
`--generate` overwrites the dataset using the given seed (42 by default).

Or run generation separately, including a larger/custom dataset:

```bash
uv run python generate_data.py --seed 123 --customers 500 --products 80 --orders 10000
uv run python sql_demo.py
```

Inspect the SQL and optimized execution plan for a specific report:

```bash
uv run python sql_demo.py --only 03_top_products --show-sql --explain
```

Repeat `--only` to select multiple reports. Custom directories are supported:

```bash
uv run python generate_data.py --output-dir scratch/retail --orders 100
uv run python sql_demo.py --data-dir scratch/retail --output-dir scratch/reports
```

The project retains its original Python requirement (`>=3.15`). The demo source
itself also runs on Python 3.10+ with a compatible Polars 2.2.0 installation;
without uv, in a separate virtual environment, install `polars==2.2.0` and run
`python generate_data.py` followed by `python sql_demo.py`.

## Data model

Default generation uses a local `random.Random(42)` and a fixed 2025 date range;
the same seed and parameters reproduce the same table contents in this
pinned environment. `data/manifest.json` records the seed, parameters, row
counts, and Polars version. No current dates or network access are used during
generation or querying.

| Table | Default rows | Key fields |
| --- | ---: | --- |
| `customers` | 200 | `customer_id`, name, nullable email, region, segment |
| `products` | 40 | `product_id`, name, category, list price in cents |
| `orders` | 2,000 | `order_id`, customer FK, order date, status |
| `order_items` | 6,015 with seed 42 | order/product FKs, quantity, unit price, line discount |

Each order has 1–5 distinct products (limited by the product count). The final
10% of customers, at least one, deliberately have no orders, and every 11th
customer has a missing email. There are five product categories and four order
statuses: `completed`, `shipped`, `pending`, and `cancelled`.

### Revenue rules

- Only **completed and shipped** orders contribute to revenue.
- Each sales row represents **one order line**, not a whole order.
- `net_cents = quantity * unit_price_cents - discount_cents`.
- `discount_cents` is a **whole-line discount**, not a per-unit discount.
- All stored prices and revenue sums use integer cents; dollars are calculated
  only for presentation. No taxes, shipping fees, or returns are modeled.
- `COUNT(DISTINCT order_id)` avoids counting a multi-line order more than once.
- Average order value uses the complete paid order total, not average line value.
- SQL fractional literals produce Decimal results in this version; `ROUND(x, 2)`
  rounds the value but may retain trailing zeros in its displayed scale.
- Monthly results contain months with paid orders, not a zero-filled calendar.

## SQL feature tour

`sql/00_sales.sql` builds the shared `sales` relation using a CTE, expressions,
three inner joins, and an `IN` filter. It is registered as a **lazy query plan**,
not materialized as an extra file.

| SQL file | Demonstrated features | Result |
| --- | --- | --- |
| `01_region_revenue.sql` | `GROUP BY`, `HAVING`, distinct counts, `SUM`, `ROUND` | Revenue by region and segment |
| `02_monthly_revenue.sql` | CTE, `DATE_TRUNC`, `CAST`, `EXTRACT` | Monthly revenue and average order value |
| `03_top_products.sql` | `ROW_NUMBER() OVER`, partitioned `SUM() OVER`, nested CTEs | Top 3 products per category and revenue share |
| `04_customer_spend.sql` | `LEFT JOIN`, `COALESCE`, `CASE`, `LOWER` | All customers, including those without paid orders |
| `05_above_average_orders.sql` | Scalar subquery over a CTE | Orders above the mean paid order value |
| `06_repeat_customers.sql` | `INTERSECT`, typed date literals | Customers with paid orders in both half-years |
| `07_data_quality.sql` | `UNION ALL`, null checks, `NOT IN` | Cross-table data quality counts |

Ranking ties are broken by product ID. Reports have explicit sort orders.
The product share denominator includes **all** paid products in the category,
not just the top three. `INTERSECT` returns distinct customer IDs.

## How SQL runs

The core pattern in `sql_demo.py` is:

```python
import polars as pl

ctx = pl.SQLContext(eager=False)
ctx.register("orders", pl.scan_parquet("data/orders.parquet"))
query = ctx.execute("""
    SELECT status, COUNT(*) AS orders
    FROM orders
    GROUP BY status
    ORDER BY orders DESC, status
""")
assert isinstance(query, pl.LazyFrame)
print(query.explain(optimized=True))
print(query.collect())
```

Polars translates SQL to its lazy execution engine; `execute()` constructs the
plan, and `collect()` runs it. Lazy Parquet scans let the optimizer push down
projections and filters where applicable. Each report is collected separately;
the shared sales relation is not an eager cache across reports. SQL files are
loaded relative to the script, while data/output paths are relative to the
current working directory.

## Tests

```bash
uv run python -m unittest discover -s tests -v
```

Tests cover deterministic generation, schemas, foreign keys, valid discounts,
Parquet round trips, lazy plans, and **all seven SQL reports**. Expected results
are calculated independently with Python dictionaries, sets, and integer
arithmetic, without using SQL or pandas. Tests also exercise the smallest valid
dataset (2 customers, 1 product, 1 order), an empty above-average result, missing
data errors, inactive customers, null emails, and product-ranking ties.
