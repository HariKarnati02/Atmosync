
{{ config(materialized='table') }}

WITH iot AS (

    SELECT *
    FROM {{ ref('stg_avocado_iot') }}

),

pricing AS (

    SELECT *
    FROM {{ ref('avocado_pricing') }}

),

joined_data AS (

    SELECT
        i.CONTAINER_ID,
        i.COMMODITY,
        i.TEMPERATURE,
        i.HUMIDITY,
        i.VIBRATION,
        i.STATUS,
        i.RECORDED_AT,
        i.ORIGIN,
        i.DESTINATION,

        p.MARKET,
        p.PRICE_PER_KG,
        p.CURRENCY,
        p.RECORDED_DATE AS PRICE_DATE

    FROM iot i

    LEFT JOIN pricing p
        ON UPPER(TRIM(i.COMMODITY)) =
           UPPER(TRIM(p.COMMODITY))

        AND UPPER(TRIM(i.ORIGIN)) =
            UPPER(TRIM(p.MARKET))

        AND p.RECORDED_DATE <= TO_DATE(i.RECORDED_AT)

)

SELECT *
FROM joined_data

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY CONTAINER_ID, RECORDED_AT
    ORDER BY PRICE_DATE DESC NULLS LAST
) = 1
