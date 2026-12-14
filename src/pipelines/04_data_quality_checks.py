#!/usr/bin/env python3

from pyspark.sql import SparkSession

# Works in both Databricks Lakeflow Jobs and VS Code SSH ($DATABRICKS_VIRTUAL_ENV)
spark = SparkSession.getActiveSession()
if spark is None:
    try:
        from databricks.connect import DatabricksSession
        spark = DatabricksSession.builder.serverless().getOrCreate()
    except (ImportError, RuntimeError):
        spark = SparkSession.builder.getOrCreate()

# Every query below returns a single integer: 0 = PASS, any non-zero value = FAIL
CHECKS = [
    # --- 1. Zero Bad Rows & Primary Key Uniqueness in Silver ---
    (
        "silver.products: zero null IDs or non-positive prices",
        """
        SELECT COUNT(*)
        FROM ecommerce_lakehouse.silver.products
        WHERE product_id IS NULL
           OR unit_price IS NULL
           OR unit_price <= 0
        """,
    ),
    (
        "silver.products: unique product_id (SCD Type 1)",
        """
        SELECT COUNT(*)
        FROM (
          SELECT product_id
          FROM ecommerce_lakehouse.silver.products
          GROUP BY product_id
          HAVING COUNT(*) > 1
        )
        """,
    ),
    (
        "silver.orders: zero invalid values or bad statuses",
        """
        SELECT COUNT(*)
        FROM ecommerce_lakehouse.silver.orders
        WHERE order_id IS NULL
           OR customer_id IS NULL
           OR product_id IS NULL
           OR quantity IS NULL OR quantity <= 0
           OR unit_price IS NULL OR unit_price <= 0
           OR line_total IS NULL OR line_total <= 0
           OR order_status IS NULL
           OR order_status NOT IN ('PENDING', 'PROCESSING', 'SHIPPED', 'DELIVERED')
           OR order_timestamp IS NULL
        """,
    ),
    (
        "silver.orders: unique order_id (no duplicates)",
        """
        SELECT COUNT(*)
        FROM (
          SELECT order_id
          FROM ecommerce_lakehouse.silver.orders
          GROUP BY order_id
          HAVING COUNT(*) > 1
        )
        """,
    ),

    # --- 2. SCD Type 2 Integrity (silver.customers) ---
    (
        "silver.customers: strictly 1 active row per customer_id",
        """
        SELECT COUNT(*)
        FROM (
          SELECT customer_id
          FROM ecommerce_lakehouse.silver.customers
          GROUP BY customer_id
          HAVING SUM(CASE WHEN is_current = TRUE THEN 1 ELSE 0 END) <> 1
        )
        """,
    ),
    (
        "silver.customers: valid effective_from / effective_to windows",
        """
        SELECT COUNT(*)
        FROM ecommerce_lakehouse.silver.customers
        WHERE (is_current = TRUE AND effective_to IS NOT NULL)
           OR (is_current = FALSE AND (effective_to IS NULL OR effective_to < effective_from))
        """,
    ),

    # --- 3. Bronze -> Silver -> Gold Reconciliation ---
    (
        "bronze.orders -> silver + quarantine: zero silent drops",
        """
        SELECT COUNT(*)
        FROM ecommerce_lakehouse.bronze.orders AS b
        LEFT JOIN ecommerce_lakehouse.silver.orders AS s
          ON TRIM(b.order_id) = s.order_id
        LEFT JOIN ecommerce_lakehouse.silver.orders_quarantine AS q
          ON SHA2(
               CONCAT_WS(
                 '|',
                 COALESCE(b.order_id, ''),
                 COALESCE(b.customer_id, ''),
                 COALESCE(b.product_id, ''),
                 COALESCE(CAST(b.quantity AS STRING), ''),
                 COALESCE(CAST(b.unit_price AS STRING), ''),
                 COALESCE(b.order_status, ''),
                 COALESCE(CAST(b.order_timestamp AS STRING), ''),
                 COALESCE(b._source_file, '')
               ),
               256
             ) = q.record_hash
        WHERE s.order_id IS NULL
          AND q.record_hash IS NULL
        """,
    ),
    (
        "silver.products -> gold.dim_products: row counts match",
        """
        SELECT ABS(
          (SELECT COUNT(*) FROM ecommerce_lakehouse.silver.products)
          - (SELECT COUNT(*) FROM ecommerce_lakehouse.gold.dim_products)
        )
        """,
    ),
    (
        "silver.customers -> gold.dim_customers: row counts match",
        """
        SELECT ABS(
          (SELECT COUNT(*) FROM ecommerce_lakehouse.silver.customers)
          - (SELECT COUNT(*) FROM ecommerce_lakehouse.gold.dim_customers)
        )
        """,
    ),
    (
        "silver.orders -> gold.fact_orders: row counts match",
        """
        SELECT ABS(
          (SELECT COUNT(*) FROM ecommerce_lakehouse.silver.orders)
          - (SELECT COUNT(*) FROM ecommerce_lakehouse.gold.fact_orders)
        )
        """,
    ),
    (
        "silver.orders -> gold.fact_orders: total revenue matches exactly",
        """
        SELECT CASE
          WHEN COALESCE((SELECT SUM(line_total) FROM ecommerce_lakehouse.silver.orders), 0)
             = COALESCE((SELECT SUM(line_total) FROM ecommerce_lakehouse.gold.fact_orders), 0)
          THEN 0
          ELSE 1
        END
        """,
    ),
    (
        "gold.fact_orders: non-empty table",
        """
        SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END
        FROM ecommerce_lakehouse.gold.fact_orders
        """,
    ),
    (
        "gold.fact_orders: all customer_sk, product_id, and date_key links valid",
        """
        SELECT COUNT(*)
        FROM ecommerce_lakehouse.gold.fact_orders AS f
        LEFT JOIN ecommerce_lakehouse.gold.dim_customers AS c
          ON f.customer_sk = c.customer_sk
        LEFT JOIN ecommerce_lakehouse.gold.dim_products AS p
          ON f.product_id = p.product_id
        LEFT JOIN ecommerce_lakehouse.gold.dim_date AS d
          ON f.order_date_key = d.date_key
        WHERE f.customer_sk IS NULL
           OR c.customer_sk IS NULL
           OR p.product_id IS NULL
           OR d.date_key IS NULL
        """,
    ),
]

failures = []

print("Running Medallion Data Quality Checks...")
print("-" * 60)

for check_name, sql in CHECKS:
    violation_count = spark.sql(sql).collect()[0][0]
    if violation_count == 0:
        print(f"[PASS] {check_name}")
    else:
        print(f"[FAIL] {check_name} -> {violation_count} violation(s)")
        failures.append(f"{check_name} ({violation_count})")

print("-" * 60)

if failures:
    failed_list = "; ".join(failures)
    raise RuntimeError(f"{len(failures)} data quality check(s) failed: {failed_list}")

print(f"All {len(CHECKS)} data quality checks passed.")