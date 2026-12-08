WITH orders AS (

    SELECT *
    FROM {{ ref('int_food_customer_orders') }}

),

transformed AS (

    SELECT
        *,

        TO_DATE(order_time) AS order_date,

        DATE_FORMAT(order_time, 'yyyy-MM')
            AS order_month,

        YEAR(order_time) AS order_year,

        MONTH(order_time) AS month_number,

        HOUR(order_time) AS order_hour,

        DATE_FORMAT(order_time, 'EEEE')
            AS day_of_week,

        CASE
            WHEN order_status = 'Completed'
            THEN amount
            ELSE 0
        END AS revenue,

        CASE
            WHEN order_status = 'Completed'
            THEN quantity
            ELSE 0
        END AS sold_quantity,

        CASE
            WHEN order_status = 'Cancelled'
            THEN 1
            ELSE 0
        END AS is_cancelled,

        CASE
            WHEN age < 25 THEN 'Under 25'
            WHEN age < 35 THEN '25-34'
            WHEN age < 45 THEN '35-44'
            ELSE '45+'
        END AS age_group,

        CASE
            WHEN HOUR(order_time) BETWEEN 6 AND 11
                THEN 'Morning'

            WHEN HOUR(order_time) BETWEEN 12 AND 16
                THEN 'Afternoon'

            WHEN HOUR(order_time) BETWEEN 17 AND 21
                THEN 'Evening'

            ELSE 'Night'
        END AS order_time_slot

    FROM orders

)

SELECT *
FROM transformed