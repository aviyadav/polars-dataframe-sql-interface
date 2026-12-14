"""Execute readable SQL examples over lazy Polars Parquet scans (no pandas)."""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from generate_data import SCHEMAS, write_dataset

SQL_DIR = Path(__file__).resolve().parent / "sql"
REPORTS = tuple(path.stem for path in sorted(SQL_DIR.glob("*.sql")) if not path.stem.startswith("00_"))


def build_context(data_dir: Path) -> pl.SQLContext:
    """Register Parquet scans, then register a SQL result as another lazy table."""
    missing = [f"{name}.parquet" for name in SCHEMAS if not (data_dir / f"{name}.parquet").is_file()]
    if missing:
        raise FileNotFoundError(
            f"Missing files in {data_dir}: {', '.join(missing)}. "
            "Run generate_data.py first, or pass --generate."
        )
    context = pl.SQLContext(eager=False)
    for name in SCHEMAS:
        context.register(name, pl.scan_parquet(data_dir / f"{name}.parquet"))
    # SQL is translated to a Polars LazyFrame plan; no data has been collected.
    sales = context.execute((SQL_DIR / "00_sales.sql").read_text())
    context.register("sales", sales)
    return context


def run_report(context: pl.SQLContext, name: str) -> pl.LazyFrame:
    if name not in REPORTS:
        raise ValueError(f"Unknown report: {name}")
    return context.execute((SQL_DIR / f"{name}.sql").read_text())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    parser.add_argument("--generate", action="store_true", help="Generate/overwrite default-size data first")
    parser.add_argument("--seed", type=int, default=42, help="Seed used with --generate")
    parser.add_argument("--only", choices=REPORTS, action="append", help="Run just this report; repeatable")
    parser.add_argument("--explain", action="store_true", help="Print each optimized lazy query plan")
    parser.add_argument("--show-sql", action="store_true", help="Print each report's SQL")
    args = parser.parse_args()
    if args.generate:
        write_dataset(args.data_dir, seed=args.seed)
    try:
        context = build_context(args.data_dir)
    except FileNotFoundError as exc:
        parser.error(str(exc))
    args.output_dir.mkdir(parents=True, exist_ok=True)
    print(f"Polars {pl.__version__} | SQLContext + lazy Parquet scans | no pandas")
    for name in dict.fromkeys(args.only or REPORTS):
        print(f"\n=== {name} ===")
        if args.show_sql:
            print((SQL_DIR / f"{name}.sql").read_text())
        query = run_report(context, name)
        if args.explain:
            print(query.explain(optimized=True))
        # Execution occurs here, not when SQLContext.execute() is called.
        result = query.collect()
        print(result.head(10))
        destination = args.output_dir / f"{name}.csv"
        result.write_csv(destination)
        print(f"Saved all {result.height:,} rows to {destination}")


if __name__ == "__main__":
    main()
