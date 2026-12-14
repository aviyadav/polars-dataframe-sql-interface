"""Check the generator and SQL against independent standard-library calculations."""

import unittest
from collections import defaultdict
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl
from polars.testing import assert_frame_equal

from generate_data import SCHEMAS, generate_tables, write_dataset
from sql_demo import REPORTS, build_context, run_report


class GeneratorTests(unittest.TestCase):
    def test_deterministic(self):
        left = generate_tables(seed=7, customers=20, products=8, orders=50)
        right = generate_tables(seed=7, customers=20, products=8, orders=50)
        for name in SCHEMAS:
            assert_frame_equal(left[name], right[name])
            self.assertEqual(left[name].schema, SCHEMAS[name])
        other = generate_tables(seed=8, customers=20, products=8, orders=50)
        self.assertFalse(left["orders"].equals(other["orders"]))

    def test_invalid_sizes(self):
        for kwargs in ({"customers": 1}, {"products": 0}, {"orders": 0}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                generate_tables(**kwargs)

    def test_referential_integrity_and_discounts(self):
        tables = generate_tables(customers=20, products=8, orders=80)
        customers = set(tables["customers"]["customer_id"])
        products = set(tables["products"]["product_id"])
        orders = set(tables["orders"]["order_id"])
        self.assertTrue(set(tables["orders"]["customer_id"]) <= customers)
        self.assertNotIn(20, tables["orders"]["customer_id"])
        self.assertEqual(set(tables["order_items"]["order_id"]), orders)
        seen = set()
        for item in tables["order_items"].iter_rows(named=True):
            self.assertIn(item["product_id"], products)
            key = item["order_id"], item["product_id"]
            self.assertNotIn(key, seen)
            seen.add(key)
            self.assertGreater(item["quantity"], 0)
            self.assertGreaterEqual(item["discount_cents"], 0)
            self.assertLess(item["discount_cents"], item["quantity"] * item["unit_price_cents"])

    def test_missing_data_error(self):
        with TemporaryDirectory() as directory:
            with self.assertRaisesRegex(FileNotFoundError, "--generate"):
                build_context(Path(directory))

    def test_smallest_dataset_runs_every_query(self):
        with TemporaryDirectory() as directory:
            write_dataset(Path(directory), customers=2, products=1, orders=1)
            context = build_context(Path(directory))
            for name in REPORTS:
                with self.subTest(report=name):
                    self.assertIsInstance(run_report(context, name).collect(), pl.DataFrame)
            customers = run_report(context, "04_customer_spend").collect()
            self.assertEqual(customers.height, 2)
            self.assertEqual(customers["paid_orders"].sum(), 1)
            self.assertEqual(run_report(context, "05_above_average_orders").collect().height, 0)


class SQLTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = TemporaryDirectory()
        cls.tables = write_dataset(Path(cls.directory.name))
        cls.context = build_context(Path(cls.directory.name))
        cls.reports = {name: run_report(cls.context, name).collect() for name in REPORTS}
        cls.orders = {row["order_id"]: row for row in cls.tables["orders"].to_dicts()}
        cls.customers = {row["customer_id"]: row for row in cls.tables["customers"].to_dicts()}
        cls.products = {row["product_id"]: row for row in cls.tables["products"].to_dicts()}
        cls.paid_items = [
            dict(item, net_cents=item["quantity"] * item["unit_price_cents"] - item["discount_cents"])
            for item in cls.tables["order_items"].to_dicts()
            if cls.orders[item["order_id"]]["status"] in ("completed", "shipped")
        ]

    @classmethod
    def tearDownClass(cls):
        cls.directory.cleanup()

    def test_lazy_execution_and_parquet_roundtrip(self):
        for name, table in self.tables.items():
            assert_frame_equal(table, pl.read_parquet(Path(self.directory.name) / f"{name}.parquet"))
        for name in REPORTS:
            self.assertIsInstance(run_report(self.context, name), pl.LazyFrame)
        self.assertIn("Parquet SCAN", run_report(self.context, REPORTS[0]).explain())

    def test_sales_relation(self):
        actual = self.context.execute("SELECT * FROM sales").collect()
        self.assertEqual(actual.height, len(self.paid_items))
        self.assertEqual(actual["net_cents"].sum(), sum(i["net_cents"] for i in self.paid_items))

    def test_region_revenue(self):
        expected = defaultdict(lambda: {"orders": set(), "cents": 0, "units": 0})
        for item in self.paid_items:
            customer = self.customers[self.orders[item["order_id"]]["customer_id"]]
            group = expected[customer["region"], customer["segment"]]
            group["orders"].add(item["order_id"])
            group["cents"] += item["net_cents"]
            group["units"] += item["quantity"]
        report = self.reports["01_region_revenue"]
        self.assertEqual(report.height, len(expected))
        for row in report.to_dicts():
            group = expected[row["region"], row["segment"]]
            self.assertEqual(row["paid_orders"], len(group["orders"]))
            self.assertEqual(row["units"], group["units"])
            self.assertEqual(row["revenue_cents"], group["cents"])
            self.assertAlmostEqual(float(row["revenue_dollars"]), group["cents"] / 100)

    def test_monthly_revenue(self):
        expected = defaultdict(lambda: {"orders": set(), "cents": 0})
        for item in self.paid_items:
            order = self.orders[item["order_id"]]
            month = order["order_date"].replace(day=1)
            expected[month]["orders"].add(item["order_id"])
            expected[month]["cents"] += item["net_cents"]
        report = self.reports["02_monthly_revenue"]
        self.assertEqual(report["month"].to_list(), sorted(expected))
        for row in report.to_dicts():
            group = expected[row["month"]]
            self.assertEqual(row["revenue_cents"], group["cents"])
            self.assertEqual(row["paid_orders"], len(group["orders"]))
            self.assertEqual(row["year"], 2025)
            self.assertAlmostEqual(
                float(row["average_order_dollars"]), group["cents"] / (100 * len(group["orders"])),
                delta=0.00501,
            )

    def test_window_ranking_and_share(self):
        totals = defaultdict(int)
        for item in self.paid_items:
            totals[item["product_id"]] += item["net_cents"]
        expected = []
        for category in sorted({p["category"] for p in self.products.values()}):
            ids = [pid for pid in totals if self.products[pid]["category"] == category]
            category_total = sum(totals[pid] for pid in ids)
            for rank, pid in enumerate(sorted(ids, key=lambda pid: (-totals[pid], pid))[:3], 1):
                expected.append((category, pid, rank, totals[pid], 100 * totals[pid] / category_total))
        report = self.reports["03_top_products"]
        self.assertEqual(report.height, len(expected))
        for row, (category, pid, rank, cents, share) in zip(report.to_dicts(), expected):
            self.assertEqual((row["category"], row["product_id"], row["category_rank"], row["revenue_cents"]),
                             (category, pid, rank, cents))
            self.assertAlmostEqual(float(row["category_share_pct"]), share, delta=0.00501)

    def test_window_ties_use_product_id(self):
        # Both products have equal revenue; the explicit secondary sort breaks ties.
        sales = pl.DataFrame({"category": ["Test", "Test"], "product_id": [2, 1],
                              "product_name": ["Two", "One"], "net_cents": [100, 100]})
        context = pl.SQLContext(sales=sales)
        result = run_report(context, "03_top_products").collect()
        self.assertEqual(result["product_id"].to_list(), [1, 2])
        self.assertEqual(result["category_rank"].to_list(), [1, 2])

    def test_customer_spend_and_null_handling(self):
        spend, orders = defaultdict(int), defaultdict(set)
        for item in self.paid_items:
            cid = self.orders[item["order_id"]]["customer_id"]
            spend[cid] += item["net_cents"]
            orders[cid].add(item["order_id"])
        report = self.reports["04_customer_spend"]
        self.assertEqual(set(report["customer_id"]), set(self.customers))
        for row in report.to_dicts():
            cid = row["customer_id"]
            self.assertEqual(row["revenue_cents"], spend[cid])
            self.assertEqual(row["paid_orders"], len(orders[cid]))
            self.assertEqual(row["contact"], self.customers[cid]["email"] or "not-provided")
            self.assertEqual(row["region"], self.customers[cid]["region"].lower())
            tier = "No paid orders" if not orders[cid] else "VIP" if spend[cid] >= 1000000 else "Regular"
            self.assertEqual(row["customer_tier"], tier)
        self.assertGreaterEqual(report.filter(pl.col("customer_tier") == "No paid orders").height, 20)

    def test_scalar_subquery(self):
        totals = defaultdict(int)
        for item in self.paid_items:
            totals[item["order_id"]] += item["net_cents"]
        # Integer cross-multiplication avoids rounding in the independent check.
        total_cents = sum(totals.values())
        expected = sorted(
            [oid for oid in totals if totals[oid] * len(totals) > total_cents],
            key=lambda oid: (-totals[oid], oid),
        )
        report = self.reports["05_above_average_orders"]
        self.assertEqual(report["order_id"].to_list(), expected)
        self.assertEqual(report["order_total_cents"].to_list(), [totals[oid] for oid in expected])

    def test_intersection(self):
        first, second = set(), set()
        for order in self.orders.values():
            if order["status"] in ("completed", "shipped"):
                target = first if order["order_date"] < date(2025, 7, 1) else second
                target.add(order["customer_id"])
        self.assertEqual(self.reports["06_repeat_customers"]["customer_id"].to_list(), sorted(first & second))

    def test_union_metrics(self):
        report = self.reports["07_data_quality"]
        self.assertEqual(dict(report.iter_rows()), {
            "customers_missing_email": sum(c["email"] is None for c in self.customers.values()),
            "orders_excluded_from_revenue": sum(o["status"] not in ("completed", "shipped") for o in self.orders.values()),
            "paid_line_items": len(self.paid_items),
        })


if __name__ == "__main__":
    unittest.main()
