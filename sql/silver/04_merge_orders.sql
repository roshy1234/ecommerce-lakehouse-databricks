WITH valid_customers AS (
  SELECT DISTINCT customer_id
  FROM ecommerce_lakehouse.silver.customers
),
valid_products AS (
  SELECT DISTINCT product_id
  FROM ecommerce_lakehouse.silver.products
),
clean_orders AS (
  SELECT
    TRIM(o.order_id)                                               AS order_id,
    TRIM(o.customer_id)                                            AS customer_id,
    TRIM(o.product_id)                                             AS product_id,
    CAST(o.quantity AS INT)                                        AS quantity,
    CAST(o.unit_price AS DECIMAL(10, 2))                           AS unit_price,
    CAST(
      CAST(o.quantity AS INT) * CAST(o.unit_price AS DECIMAL(10, 2))
      AS DECIMAL(12, 2)
    )                                                              AS line_total,
    UPPER(TRIM(o.order_status))                                    AS order_status,
    TRY_CAST(o.order_timestamp AS TIMESTAMP)                       AS order_timestamp,
    GET_JSON_OBJECT(o._rescued_data, '$.promo_code')               AS promo_code,
    GET_JSON_OBJECT(o._rescued_data, '$.payment_channel')          AS payment_channel,
    o._rescued_data                                                AS _rescued_data,
    CURRENT_TIMESTAMP()                                            AS _silver_updated_at
  FROM ecommerce_lakehouse.bronze.orders AS o
  INNER JOIN valid_customers AS c
    ON TRIM(o.customer_id) = c.customer_id
  INNER JOIN valid_products AS p
    ON TRIM(o.product_id) = p.product_id
  WHERE o.order_id IS NOT NULL
    AND o.quantity > 0
    AND o.unit_price > 0
    AND UPPER(TRIM(o.order_status)) IN ('PENDING', 'PROCESSING', 'SHIPPED', 'DELIVERED')
    AND TRY_CAST(o.order_timestamp AS TIMESTAMP) IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(o.order_id)
    ORDER BY TRY_CAST(o.order_timestamp AS TIMESTAMP) DESC, o._ingested_at DESC
  ) = 1
)
MERGE INTO ecommerce_lakehouse.silver.orders AS target
USING clean_orders AS source
ON target.order_id = source.order_id

WHEN MATCHED AND source.order_timestamp > target.order_timestamp THEN
  UPDATE SET
    target.customer_id        = source.customer_id,
    target.product_id         = source.product_id,
    target.quantity           = source.quantity,
    target.unit_price         = source.unit_price,
    target.line_total         = source.line_total,
    target.order_status       = source.order_status,
    target.order_timestamp    = source.order_timestamp,
    target.promo_code         = source.promo_code,
    target.payment_channel    = source.payment_channel,
    target._rescued_data      = source._rescued_data,
    target._silver_updated_at = source._silver_updated_at

WHEN NOT MATCHED THEN
  INSERT (
    order_id, customer_id, product_id, quantity, unit_price, line_total,
    order_status, order_timestamp, promo_code, payment_channel,
    _rescued_data, _silver_updated_at
  )
  VALUES (
    source.order_id, source.customer_id, source.product_id, source.quantity,
    source.unit_price, source.line_total, source.order_status,
    source.order_timestamp, source.promo_code, source.payment_channel,
    source._rescued_data, source._silver_updated_at
  );