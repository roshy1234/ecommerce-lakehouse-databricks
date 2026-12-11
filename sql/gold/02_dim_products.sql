CREATE OR REPLACE TABLE ecommerce_lakehouse.gold.dim_products
USING DELTA AS
SELECT
  product_id,
  product_name,
  category,
  unit_price AS current_unit_price,
  in_stock,
  updated_at AS last_updated_at
FROM ecommerce_lakehouse.silver.products;