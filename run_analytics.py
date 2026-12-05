"""ينفذ ملفات SQL بتاعة العضو 5 على Snowflake. حطه في جذر الـ repo."""
import os
import sys

import snowflake.connector

FILES = ["analytics.sql", "golden_cross.sql", "signal_report.sql"]


def main():
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=os.environ["SNOWFLAKE_SCHEMA"],
        role=os.environ.get("SNOWFLAKE_ROLE") or None,
    )
    try:
        for f in FILES:
            print(f"Running {f}", flush=True)
            with open(f, encoding="utf-8") as fh:
                for cur in conn.execute_string(fh.read()):
                    print(f"  -> {cur.rowcount} rows", flush=True)
    finally:
        conn.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"FAILED: {e}", file=sys.stderr)
        sys.exit(1)
