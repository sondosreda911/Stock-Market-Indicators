{{ config(materialized='view') }}

SELECT
    TICKER,
    TRADE_DATE,
    DAILY_RETURN,
    MA20,
    MA50,
    VOLATILITY_20,
    RSI_14
FROM {{ ref('stg_stock_indicators') }}
