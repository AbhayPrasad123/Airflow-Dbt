WITH customers AS (

    SELECT *
    FROM {{ ref('stg_food_customers') }}

),

orders AS (

    SELECT *
    FROM {{ ref('stg_food_orders') }}

),

joined AS (

    SELECT
        c.customer_id,
        c.customer_name,
        c.city,
        c.age,
        o.order_id,
        o.transaction_id,
        o.food,
        o.quantity,
        o.price,
        o.order_time,
        o.payment_method,
        o.order_status,
        o.quantity * o.price AS amount

    FROM customers c

    INNER JOIN orders o
        ON c.customer_id = o.customer_id

)

SELECT *
FROM joined