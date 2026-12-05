"""
تحميل curated/indicators/indicators.parquet إلى Snowflake باستخدام MERGE
(بيحدّث الصفوف الموجودة ويضيف الجديدة، فمفيش تكرار لو اتشغل أكتر من مرة).

الجداول:  STOCK_PRICES(TICKER, TRADE_DATE, OPEN, HIGH, LOW, CLOSE, VOLUME)
          STOCK_INDICATORS(TRADE_DATE, TICKER, DAILY_RETURN, MA20, MA50, VOLATILITY_20, RSI_14)

متغيرات البيئة: SNOWFLAKE_* (إجبارية) - PARQUET_PATH - LOAD_ONLY_WARM (الافتراضي 1)
"""
import os
import sys

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

PARQUET_PATH = os.environ.get("PARQUET_PATH", "curated/indicators/indicators.parquet")
# 1 = مؤشرات الصفوف اللي اتحسبت على 50 يوم تاريخ على الأقل بس تتحدّث/تتضاف،
#     علشان أول أيام الـ window (MA50 ناقصة) ما تكتبش فوق قيم أدق موجودة قبل كده.
ONLY_WARM = os.environ.get("LOAD_ONLY_WARM", "1") == "1"

PRICE_COLS = ["TICKER", "TRADE_DATE", "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME"]
IND_COLS = ["TRADE_DATE", "TICKER", "DAILY_RETURN", "MA20", "MA50", "VOLATILITY_20", "RSI_14"]
PRICE_KEYS = ["TICKER", "TRADE_DATE"]
IND_KEYS = ["TRADE_DATE", "TICKER"]


def nan_to_none(df):
    """NaN -> NULL (علشان Snowflake ما يخزنش NaN)."""
    df = df.astype(object)
    return df.where(pd.notnull(df), None)


def prepare(raw):
    df = raw.rename(columns={"vol20": "volatility_20", "rsi14": "rsi_14"}).copy()
    df.columns = [c.upper() for c in df.columns]
    df["TRADE_DATE"] = pd.to_datetime(df["TRADE_DATE"]).dt.date
    df = df.drop_duplicates(subset=PRICE_KEYS)

    prices = df[PRICE_COLS].copy()
    prices["VOLUME"] = prices["VOLUME"].astype("Int64")

    ind = df
    if ONLY_WARM and "IS_WARM" in ind.columns:
        ind = ind[ind["IS_WARM"].astype(bool)]
    ind = ind[IND_COLS].copy()
    return nan_to_none(prices), nan_to_none(ind)


def merge_sql(target, stage, cols, keys):
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    upd = ", ".join(f"t.{c} = s.{c}" for c in cols if c not in keys)
    ins_cols = ", ".join(cols)
    ins_vals = ", ".join(f"s.{c}" for c in cols)
    return (f"MERGE INTO {target} t USING {stage} s ON {on} "
            f"WHEN MATCHED THEN UPDATE SET {upd} "
            f"WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals})")


def load_one(conn, df, target, stage, cols, keys):
    cur = conn.cursor()
    cur.execute(f"CREATE OR REPLACE TEMPORARY TABLE {stage} LIKE {target}")
    ok, _, nrows, _ = write_pandas(conn, df, stage, quote_identifiers=False)
    if not ok or nrows != len(df):
        raise RuntimeError(f"{stage}: staged {nrows} of {len(df)} rows")
    cur.execute(merge_sql(target, stage, cols, keys))
    res = cur.fetchone()
    print(f"{target}: staged={nrows} merge_result={res}", flush=True)


def validate(conn, target, keys):
    cur = conn.cursor()
    key_expr = " || '|' || ".join(f"TO_VARCHAR({k})" for k in keys)
    total, distinct, mn, mx = cur.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT {key_expr}), MIN(TRADE_DATE), MAX(TRADE_DATE) FROM {target}"
    ).fetchone()
    print(f"{target}: rows={total} distinct_keys={distinct} dates={mn}..{mx}", flush=True)
    if total != distinct:
        raise RuntimeError(f"{target}: duplicate keys found ({total - distinct})")


def main():
    if not os.path.exists(PARQUET_PATH):
        raise FileNotFoundError(PARQUET_PATH)
    raw = pd.read_parquet(PARQUET_PATH)
    print(f"Read {len(raw)} rows from {PARQUET_PATH}", flush=True)
    prices, ind = prepare(raw)
    print(f"prices={len(prices)} indicators={len(ind)} (only_warm={ONLY_WARM})", flush=True)

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE") or None,
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
    )
    try:
        load_one(conn, prices, "STOCK_PRICES", "STG_STOCK_PRICES", PRICE_COLS, PRICE_KEYS)
        load_one(conn, ind, "STOCK_INDICATORS", "STG_STOCK_INDICATORS", IND_COLS, IND_KEYS)
        validate(conn, "STOCK_PRICES", PRICE_KEYS)
        validate(conn, "STOCK_INDICATORS", IND_KEYS)
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"FAILED: {e}", file=sys.stderr)
        sys.exit(1)
