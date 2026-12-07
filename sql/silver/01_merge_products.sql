MERGE INTO ecommerce_lakehouse.silver.products AS target
USING (
  SELECT
    TRIM(product_id)                   AS product_id,
    TRIM(product_name)                 AS product_name,
    TRIM(category)                     AS category,
    CAST(unit_price AS DECIMAL(10, 2)) AS unit_price,
    CAST(in_stock AS BOOLEAN)          AS in_stock,
    CAST(updated_at AS TIMESTAMP)      AS updated_at,
    CURRENT_TIMESTAMP()                AS _silver_updated_at
  FROM ecommerce_lakehouse.bronze.products
  WHERE product_id IS NOT NULL
    AND unit_price > 0
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(product_id)
    ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingested_at DESC
  ) = 1
) AS source
ON target.product_id = source.product_id

WHEN MATCHED AND source.updated_at > target.updated_at THEN
  UPDATE SET
    target.product_name       = source.product_name,
    target.category           = source.category,
    target.unit_price         = source.unit_price,
    target.in_stock           = source.in_stock,
    target.updated_at         = source.updated_at,
    target._silver_updated_at = source._silver_updated_at

WHEN NOT MATCHED THEN
  INSERT (
    product_id, product_name, category, unit_price,
    in_stock, updated_at, _silver_updated_at
  )
  VALUES (
    source.product_id, source.product_name, source.category, source.unit_price,
    source.in_stock, source.updated_at, source._silver_updated_at
  );