WITH valid_customers AS (
  SELECT DISTINCT customer_id
  FROM ecommerce_lakehouse.silver.customers
),
valid_products AS (
  SELECT DISTINCT product_id
  FROM ecommerce_lakehouse.silver.products
),
evaluated_orders AS (
  SELECT
    SHA2(
      CONCAT_WS(
        '|',
        COALESCE(o.order_id, ''),
        COALESCE(o.customer_id, ''),
        COALESCE(o.product_id, ''),
        COALESCE(CAST(o.quantity AS STRING), ''),
        COALESCE(CAST(o.unit_price AS STRING), ''),
        COALESCE(o.order_status, ''),
        COALESCE(CAST(o.order_timestamp AS STRING), ''),
        COALESCE(o._source_file, '')
      ),
      256
    ) AS record_hash,
    o.order_id,
    o.customer_id,
    o.product_id,
    o.quantity,
    o.unit_price,
    o.order_status,
    CAST(o.order_timestamp AS STRING) AS order_timestamp,
    o._rescued_data,
    o._source_file,
    o._ingested_at,
    NULLIF(
      CONCAT_WS(
        '; ',
        CASE WHEN o.order_id IS NULL THEN 'NULL_ORDER_ID' END,
        CASE WHEN o.customer_id IS NULL THEN 'NULL_CUSTOMER_ID' END,
        CASE WHEN o.product_id IS NULL THEN 'NULL_PRODUCT_ID' END,
        CASE WHEN o.quantity IS NULL OR o.quantity <= 0 THEN 'INVALID_QUANTITY' END,
        CASE WHEN o.unit_price IS NULL OR o.unit_price <= 0 THEN 'INVALID_UNIT_PRICE' END,
        CASE
          WHEN o.order_status IS NULL
            OR UPPER(TRIM(o.order_status)) NOT IN ('PENDING', 'PROCESSING', 'SHIPPED', 'DELIVERED')
          THEN 'INVALID_STATUS'
        END,
        CASE WHEN TRY_CAST(o.order_timestamp AS TIMESTAMP) IS NULL THEN 'INVALID_TIMESTAMP' END,
        CASE WHEN o.customer_id IS NOT NULL AND c.customer_id IS NULL THEN 'ORPHAN_CUSTOMER_ID' END,
        CASE WHEN o.product_id IS NOT NULL AND p.product_id IS NULL THEN 'ORPHAN_PRODUCT_ID' END
      ),
      ''
    ) AS quarantine_reason
  FROM ecommerce_lakehouse.bronze.orders AS o
  LEFT JOIN valid_customers AS c
    ON TRIM(o.customer_id) = c.customer_id
  LEFT JOIN valid_products AS p
    ON TRIM(o.product_id) = p.product_id
),
bad_orders AS (
  SELECT *
  FROM evaluated_orders
  WHERE quarantine_reason IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY record_hash
    ORDER BY _ingested_at DESC
  ) = 1
)
MERGE INTO ecommerce_lakehouse.silver.orders_quarantine AS target
USING bad_orders AS source
ON target.record_hash = source.record_hash

WHEN NOT MATCHED THEN
  INSERT (
    record_hash, order_id, customer_id, product_id, quantity, unit_price,
    order_status, order_timestamp, _rescued_data, _source_file,
    _ingested_at, quarantine_reason, _quarantined_at
  )
  VALUES (
    source.record_hash, source.order_id, source.customer_id, source.product_id,
    source.quantity, source.unit_price, source.order_status, source.order_timestamp,
    source._rescued_data, source._source_file, source._ingested_at,
    source.quarantine_reason, CURRENT_TIMESTAMP()
  );