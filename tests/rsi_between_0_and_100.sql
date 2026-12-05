SELECT *
FROM {{ ref('fct_stock_indicators') }}
WHERE RSI_14 IS NOT NULL
  AND (RSI_14 < 0 OR RSI_14 > 100)
