CREATE TABLE IF NOT EXISTS ecommerce_lakehouse.silver.products (
  product_id         STRING          NOT NULL,
  product_name       STRING,
  category           STRING,
  unit_price         DECIMAL(10, 2),
  in_stock           BOOLEAN,
  updated_at         TIMESTAMP,
  _silver_updated_at TIMESTAMP
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ecommerce_lakehouse.silver.customers (
  customer_sk        BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
  customer_id        STRING          NOT NULL,
  full_name          STRING,
  email              STRING,
  city               STRING,
  state              STRING,
  loyalty_tier       STRING,
  row_hash           STRING          NOT NULL,
  effective_from     TIMESTAMP       NOT NULL,
  effective_to       TIMESTAMP,
  is_current         BOOLEAN         NOT NULL,
  _silver_updated_at TIMESTAMP
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ecommerce_lakehouse.silver.orders_quarantine (
  record_hash        STRING          NOT NULL,
  order_id           STRING,
  customer_id        STRING,
  product_id         STRING,
  quantity           BIGINT,
  unit_price         DOUBLE,
  order_status       STRING,
  order_timestamp    STRING,
  _rescued_data      STRING,
  _source_file       STRING,
  _ingested_at       TIMESTAMP,
  quarantine_reason  STRING          NOT NULL,
  _quarantined_at    TIMESTAMP       NOT NULL
)
USING DELTA;

CREATE TABLE IF NOT EXISTS ecommerce_lakehouse.silver.orders (
  order_id           STRING          NOT NULL,
  customer_id        STRING          NOT NULL,
  product_id         STRING          NOT NULL,
  quantity           INT             NOT NULL,
  unit_price         DECIMAL(10, 2)  NOT NULL,
  line_total         DECIMAL(12, 2)  NOT NULL,
  order_status       STRING          NOT NULL,
  order_timestamp    TIMESTAMP       NOT NULL,
  promo_code         STRING,
  payment_channel    STRING,
  _rescued_data      STRING,
  _silver_updated_at TIMESTAMP
)
USING DELTA;