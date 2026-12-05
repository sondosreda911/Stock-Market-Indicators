"""
Stock Market Indicators - Main Pipeline DAG
Extract -> Validate -> PySpark -> Snowflake -> dbt -> SQL Analytics
(الـ repo flat: السكريبتات في جذر الـ repo، وده اللي متركب على /opt/airflow/project)
"""
import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

log = logging.getLogger(__name__)

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")
DBT_BIN = os.getenv("DBT_BIN", "dbt")
NY = pendulum.timezone("America/New_York")

# ====== أسماء ملفات لسه محتاجة تأكيد من الفريق ======
LOAD_SCRIPT = "load_to_snowflake.py"   # العضو 3
DBT_DIR = "."                        # العضو 4 (فولدر مشروع dbt فيه profiles.yml)

# تاريخ التشغيل بتوقيت نيويورك (نفس اسم فولدر raw/prices/<date>)
RUN_DATE = "{{ data_interval_end.in_timezone('America/New_York').strftime('%Y-%m-%d') }}"
# تشغيل تجريبي: sample_mode=1 -> tickers_test.txt و6 شهور بس
TICKERS_FILE = "{{ 'tickers_test.txt' if params.sample_mode == '1' else 'tickers.txt' }}"
PERIOD = "{{ '6mo' if params.sample_mode == '1' else '2y' }}"

RAW_DIR = "raw/prices"
RAW_DAY_DIR = f"{RAW_DIR}/{RUN_DATE}"
CURATED_DIR = "curated/indicators"


def on_failure(context):
    ti = context["task_instance"]
    log.error(
        "Task FAILED | dag=%s task=%s run=%s try=%s | log=%s",
        ti.dag_id, ti.task_id, context["run_id"], ti.try_number, ti.log_url,
    )


def on_success(context):
    ti = context["task_instance"]
    log.info("Task OK | dag=%s task=%s run=%s", ti.dag_id, ti.task_id, context["run_id"])


default_args = {
    "owner": "member6",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": on_failure,
    "on_success_callback": on_success,
}


def bash(task_id, command, timeout_min=60):
    return BashOperator(
        task_id=task_id,
        bash_command=f"set -euo pipefail; cd {PROJECT_DIR}; {command}",
        env={"RUN_DATE": RUN_DATE, "SAMPLE_MODE": "{{ params.sample_mode }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=timeout_min),
    )


with DAG(
    dag_id="stock_market_pipeline",
    description="End-to-end stock indicators pipeline",
    default_args=default_args,
    start_date=pendulum.datetime(2025, 1, 1, tz=NY),
    schedule="30 18 * * 1-5",   # الاثنين-الجمعة 6:30 م نيويورك (بعد إغلاق البورصة)
    catchup=False,
    max_active_runs=1,
    params={
        "sample_mode": Param("0", enum=["0", "1"],
                             description="1 = tickers_test.txt و6 شهور بس"),
    },
    tags=["stocks", "end-to-end"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    extract = bash(
        "extract_stock_data",
        f"python extract_prices.py --tickers-file {TICKERS_FILE} "
        f"--run-date {RUN_DATE} --output-dir {RAW_DIR} --period {PERIOD}",
        timeout_min=120,
    )

    validate = bash(
        "validate_raw_data",
        f"python validate_raw.py {RAW_DAY_DIR}",
        timeout_min=15,
    )

    process = bash(
        "process_with_pyspark",
        f"python process_indicators.py --input-dir {RAW_DAY_DIR} --output-dir {CURATED_DIR}",
    )

    load = bash("load_to_snowflake", f"python {LOAD_SCRIPT}")

    dbt_run = bash(
        "run_dbt_models",
        f"cd {DBT_DIR} && ({DBT_BIN} deps --profiles-dir . || true) && "
        f"{DBT_BIN} run --profiles-dir . && {DBT_BIN} test --profiles-dir .",
    )

    analytics = bash("generate_sql_analytics", "python run_analytics.py")

    end = EmptyOperator(task_id="end")

    # all_success (الافتراضي): أي Task تفشل بتمنع اللي بعدها
    start >> extract >> validate >> process >> load >> dbt_run >> analytics >> end
