WITH source_data AS (

    SELECT *
    FROM {{ source('food_bronze', 'food_orders_raw') }}

),

cleaned AS (

    SELECT DISTINCT
        CAST(order_id AS INT) AS order_id,
        CAST(customer_id AS INT) AS customer_id,
        TRIM(transaction_id) AS transaction_id,
        TRIM(food) AS food,
        CAST(quantity AS INT) AS quantity,
        CAST(price AS DECIMAL(10,2)) AS price,
        CAST(order_time AS TIMESTAMP) AS order_time,
        TRIM(payment_method) AS payment_method,
        INITCAP(TRIM(order_status)) AS order_status

    FROM source_data

    WHERE order_id IS NOT NULL
      AND customer_id IS NOT NULL
      AND food IS NOT NULL
      AND price IS NOT NULL
      AND quantity > 0
      AND price >= 0

)

SELECT *
FROM cleaned