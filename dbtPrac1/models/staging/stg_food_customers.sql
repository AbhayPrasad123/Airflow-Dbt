WITH source_data AS (

    SELECT *
    FROM {{ source('food_bronze', 'food_customers_raw') }}

),

cleaned AS (

    SELECT DISTINCT
        CAST(customer_id AS INT) AS customer_id,
        TRIM(customer_name) AS customer_name,
        INITCAP(TRIM(city)) AS city,
        CAST(age AS INT) AS age

    FROM source_data

    WHERE customer_id IS NOT NULL

)

SELECT *
FROM cleaned