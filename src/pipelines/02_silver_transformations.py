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
SILVER_SQL_DIR = PROJECT_ROOT / "sql" / "silver"

# 1. Create Silver tables if they do not exist yet
ddl_text = (SILVER_SQL_DIR / "00_create_silver_tables.sql").read_text()
for statement in ddl_text.split(";"):
    if statement.strip():
        spark.sql(statement)

# 2. Run Silver merges strictly in dependency order (1 statement per file)
MERGE_FILES = [
    "01_merge_products.sql",
    "02_merge_customers.sql",
    "03_merge_orders_quarantine.sql",
    "04_merge_orders.sql",
]

for filename in MERGE_FILES:
    print(f"Running {filename}...")
    sql_text = (SILVER_SQL_DIR / filename).read_text()
    spark.sql(sql_text)

# 3. Print row counts to confirm
for table in ["products", "customers", "orders_quarantine", "orders"]:
    count = spark.table(f"ecommerce_lakehouse.silver.{table}").count()
    print(f"silver.{table:<18}: {count}")