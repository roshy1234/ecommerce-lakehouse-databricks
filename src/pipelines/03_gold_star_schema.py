#!/usr/bin/env python3

from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()
if spark is None:
    try:
        from databricks.connect import DatabricksSession
        spark = DatabricksSession.builder.serverless().getOrCreate()
    except (ImportError, RuntimeError):
        spark = SparkSession.builder.getOrCreate()

start_dir = Path(__file__).resolve().parent if "__file__" in globals() else Path.cwd().resolve()
PROJECT_ROOT = next(p for p in [start_dir, *start_dir.parents] if (p / "sql").is_dir())
GOLD_SQL_DIR = PROJECT_ROOT / "sql" / "gold"

# 1. Build Gold dimensions first, then the fact table (1 statement per file)
GOLD_FILES = [
    "01_dim_date.sql",
    "02_dim_products.sql",
    "03_dim_customers.sql",
    "04_fact_orders.sql",
]

for filename in GOLD_FILES:
    print(f"Running {filename}...")
    sql_text = (GOLD_SQL_DIR / filename).read_text()
    spark.sql(sql_text)

# 2. Print row counts to confirm
for table in ["dim_date", "dim_products", "dim_customers", "fact_orders"]:
    count = spark.table(f"ecommerce_lakehouse.gold.{table}").count()
    print(f"gold.{table:<15}: {count}")

# 3. Quick reconciliation check (must match silver.orders with 0 missing keys)
silver_orders = spark.table("ecommerce_lakehouse.silver.orders").count()
gold_orders = spark.table("ecommerce_lakehouse.gold.fact_orders").count()
missing_sk = (
    spark.table("ecommerce_lakehouse.gold.fact_orders")
    .filter("customer_sk IS NULL")
    .count()
)
print(f"Reconciliation -> silver.orders: {silver_orders} | gold.fact_orders: {gold_orders} | missing customer_sk: {missing_sk}")