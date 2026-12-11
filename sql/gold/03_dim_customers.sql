CREATE OR REPLACE TABLE ecommerce_lakehouse.gold.dim_customers
USING DELTA AS
SELECT
  customer_sk,
  customer_id,
  full_name,
  email,
  city,
  state,
  loyalty_tier,
  effective_from,
  effective_to,
  is_current
FROM ecommerce_lakehouse.silver.customers;