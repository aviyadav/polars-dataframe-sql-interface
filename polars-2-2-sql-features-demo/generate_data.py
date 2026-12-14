"""Generate deterministic retail data using Python's standard library and Polars."""

from __future__ import annotations

import argparse
import json
import random
from datetime import date, timedelta
from pathlib import Path

import polars as pl

SCHEMAS = {
    "customers": {
        "customer_id": pl.Int64, "customer_name": pl.String,
        "email": pl.String, "region": pl.String, "segment": pl.String,
    },
    "products": {
        "product_id": pl.Int64, "product_name": pl.String,
        "category": pl.String, "list_price_cents": pl.Int64,
    },
    "orders": {
        "order_id": pl.Int64, "customer_id": pl.Int64,
        "order_date": pl.Date, "status": pl.String,
    },
    "order_items": {
        "order_id": pl.Int64, "product_id": pl.Int64, "quantity": pl.Int64,
        "unit_price_cents": pl.Int64, "discount_cents": pl.Int64,
    },
}


def generate_tables(
    *, seed: int = 42, customers: int = 200, products: int = 40, orders: int = 2000,
) -> dict[str, pl.DataFrame]:
    """Build four related tables; reserve the last 10% of customers as inactive.

    Prices and whole-line discounts are integer cents. Every order has at least
    one item, and each product occurs at most once within an order.
    """
    if customers < 2 or products < 1 or orders < 1:
        raise ValueError("Require customers >= 2, products >= 1, and orders >= 1")
    rng = random.Random(seed)
    customer_rows = [
        (i, f"Customer {i:04d}", None if i % 11 == 0 else f"customer{i}@example.test",
         rng.choice(["North", "South", "East", "West"]),
         rng.choice(["Consumer", "Business", "Enterprise"]))
        for i in range(1, customers + 1)
    ]
    categories = ["Electronics", "Home", "Outdoors", "Books", "Clothing"]
    product_rows = [
        (i, f"Product {i:03d}", categories[(i - 1) % len(categories)], rng.randint(500, 25000))
        for i in range(1, products + 1)
    ]
    prices = {row[0]: row[3] for row in product_rows}
    active_customers = customers - max(1, customers // 10)
    order_rows, item_rows = [], []
    for order_id in range(1, orders + 1):
        # Guarantee at least one paid order even for a tiny demonstration.
        status = "completed" if order_id == 1 else rng.choices(
            ["completed", "shipped", "pending", "cancelled"], weights=[65, 20, 10, 5]
        )[0]
        order_rows.append((
            order_id, rng.randint(1, active_customers),
            date(2025, 1, 1) + timedelta(days=rng.randrange(365)), status,
        ))
        for product_id in rng.sample(range(1, products + 1), rng.randint(1, min(5, products))):
            quantity = rng.randint(1, 4)
            unit_price = prices[product_id]
            discount_pct = rng.choice([0, 0, 0, 5, 10, 15])
            discount = quantity * unit_price * discount_pct // 100
            item_rows.append((order_id, product_id, quantity, unit_price, discount))
    rows = dict(zip(SCHEMAS, [customer_rows, product_rows, order_rows, item_rows]))
    return {
        name: pl.DataFrame(rows[name], schema=schema, orient="row")
        for name, schema in SCHEMAS.items()
    }


def write_dataset(
    output_dir: Path, *, seed: int = 42, customers: int = 200,
    products: int = 40, orders: int = 2000,
) -> dict[str, pl.DataFrame]:
    tables = generate_tables(seed=seed, customers=customers, products=products, orders=orders)
    output_dir.mkdir(parents=True, exist_ok=True)
    for name, table in tables.items():
        table.write_parquet(output_dir / f"{name}.parquet")
    manifest = {
        "seed": seed, "polars_version": pl.__version__, "date_range": ["2025-01-01", "2025-12-31"],
        "parameters": {"customers": customers, "products": products, "orders": orders},
        "rows": {name: table.height for name, table in tables.items()},
    }
    (output_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return tables


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=Path("data"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--customers", type=int, default=200)
    parser.add_argument("--products", type=int, default=40)
    parser.add_argument("--orders", type=int, default=2000)
    args = parser.parse_args()
    try:
        tables = write_dataset(**vars(args))
    except ValueError as exc:
        parser.error(str(exc))
    for name, table in tables.items():
        print(f"{name:12s} {table.height:>7,d} rows -> {args.output_dir / (name + '.parquet')}")


if __name__ == "__main__":
    main()
