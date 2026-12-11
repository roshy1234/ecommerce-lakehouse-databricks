CREATE OR REPLACE TABLE ecommerce_lakehouse.gold.dim_date
USING DELTA AS
WITH date_bounds AS (
  SELECT
    CAST(DATE_TRUNC('YEAR', MIN(order_timestamp)) AS DATE) AS start_date,
    DATE_SUB(ADD_MONTHS(CAST(DATE_TRUNC('YEAR', MAX(order_timestamp)) AS DATE), 12), 1) AS end_date
  FROM ecommerce_lakehouse.silver.orders
),
calendar AS (
  SELECT EXPLODE(SEQUENCE(start_date, end_date, INTERVAL 1 DAY)) AS full_date
  FROM date_bounds
)
SELECT
  CAST(DATE_FORMAT(full_date, 'yyyyMMdd') AS INT) AS date_key,
  full_date,
  YEAR(full_date)                                 AS year,
  QUARTER(full_date)                              AS quarter,
  MONTH(full_date)                                AS month_num,
  DATE_FORMAT(full_date, 'MMMM')                  AS month_name,
  DAY(full_date)                                  AS day_of_month,
  DATE_FORMAT(full_date, 'EEEE')                  AS day_name,
  CASE WHEN DAYOFWEEK(full_date) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM calendar;