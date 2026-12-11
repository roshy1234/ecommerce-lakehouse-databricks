CREATE OR REPLACE TABLE ecommerce_lakehouse.gold.fact_orders
USING DELTA AS
WITH customer_versions AS (
  SELECT
    customer_sk,
    customer_id,
    effective_from,
    effective_to,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY effective_from ASC
    ) = 1 AS is_first_version
  FROM ecommerce_lakehouse.gold.dim_customers
)
SELECT
  o.order_id,
  c.customer_sk,
  o.product_id,
  CAST(DATE_FORMAT(o.order_timestamp, 'yyyyMMdd') AS INT) AS order_date_key,
  o.order_timestamp,
  o.order_status,
  o.promo_code,
  o.payment_channel,
  o.quantity,
  o.unit_price,
  o.line_total
FROM ecommerce_lakehouse.silver.orders AS o
LEFT JOIN customer_versions AS c
  ON o.customer_id = c.customer_id
 AND (
   (
     o.order_timestamp >= c.effective_from
     AND (o.order_timestamp < c.effective_to OR c.effective_to IS NULL)
   )
   OR (
     c.is_first_version = TRUE
     AND o.order_timestamp < c.effective_from
   )
 );