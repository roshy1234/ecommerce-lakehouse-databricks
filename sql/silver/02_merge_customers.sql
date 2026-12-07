WITH latest_bronze AS (
  SELECT
    TRIM(customer_id)                AS customer_id,
    TRIM(full_name)                  AS full_name,
    LOWER(TRIM(email))               AS email,
    TRIM(city)                       AS city,
    UPPER(TRIM(state))               AS state,
    TRIM(loyalty_tier)               AS loyalty_tier,
    CAST(updated_at AS TIMESTAMP)    AS updated_at,
    SHA2(
      CONCAT_WS(
        '|',
        COALESCE(TRIM(full_name), ''),
        COALESCE(LOWER(TRIM(email)), ''),
        COALESCE(TRIM(city), ''),
        COALESCE(UPPER(TRIM(state)), ''),
        COALESCE(TRIM(loyalty_tier), '')
      ),
      256
    )                                AS row_hash
  FROM ecommerce_lakehouse.bronze.customers
  WHERE customer_id IS NOT NULL
    AND updated_at IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TRIM(customer_id)
    ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _ingested_at DESC
  ) = 1
),
staged_updates AS (
  -- Copy 1: Real key (inserts brand-new customers OR closes changed current rows)
  SELECT
    b.customer_id AS merge_key,
    b.*
  FROM latest_bronze AS b

  UNION ALL

  -- Copy 2: NULL key (inserts the brand-new active version ONLY for changed customers)
  SELECT
    CAST(NULL AS STRING) AS merge_key,
    b.*
  FROM latest_bronze AS b
  INNER JOIN ecommerce_lakehouse.silver.customers AS t
    ON b.customer_id = t.customer_id
   AND t.is_current = TRUE
  WHERE b.row_hash <> t.row_hash
    AND b.updated_at > t.effective_from
)
MERGE INTO ecommerce_lakehouse.silver.customers AS target
USING staged_updates AS source
ON target.customer_id = source.merge_key
AND target.is_current = TRUE

WHEN MATCHED
  AND target.row_hash <> source.row_hash
  AND source.updated_at > target.effective_from
THEN UPDATE SET
  target.effective_to       = source.updated_at,
  target.is_current         = FALSE,
  target._silver_updated_at = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
  customer_id,
  full_name,
  email,
  city,
  state,
  loyalty_tier,
  row_hash,
  effective_from,
  effective_to,
  is_current,
  _silver_updated_at
)
VALUES (
  source.customer_id,
  source.full_name,
  source.email,
  source.city,
  source.state,
  source.loyalty_tier,
  source.row_hash,
  source.updated_at,
  CAST(NULL AS TIMESTAMP),
  TRUE,
  CURRENT_TIMESTAMP()
);