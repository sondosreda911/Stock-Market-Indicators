{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['TICKER', 'TRADE_DATE'],
    on_schema_change='sync_all_columns'
) }}

SELECT
    TICKER,
    TRADE_DATE,
    DAILY_RETURN,
    MA20,
    MA50,
    VOLATILITY_20,
    RSI_14
FROM {{ ref('int_stock_indicators') }}

{% if is_incremental() %}
WHERE TRADE_DATE >= (
    SELECT DATEADD(day, -{{ var('lookback_days', 5) }}, MAX(TRADE_DATE))
    FROM {{ this }}
)
{% endif %}
