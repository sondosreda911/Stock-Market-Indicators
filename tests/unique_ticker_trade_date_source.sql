SELECT
    TICKER,
    TRADE_DATE,
    COUNT(*) AS n
FROM {{ ref('stg_stock_indicators') }}
GROUP BY TICKER, TRADE_DATE
HAVING COUNT(*) > 1
