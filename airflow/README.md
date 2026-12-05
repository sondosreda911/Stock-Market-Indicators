# Airflow Orchestration - Stock Market Pipeline (Member 6)

## الهدف
تشغيل الـ Pipeline بالكامل تلقائيًا في أيام التداول:
`extract_stock_data → validate_raw_data → process_with_pyspark → load_to_snowflake → run_dbt_models → generate_sql_analytics`

## هيكل الـ Repo (flat)
```
Stock-Market-Indicators/
├── airflow/                 (الملفات دي)
├── extract_prices.py        (العضو 1)
├── validate_raw.py
├── tickers.txt / tickers_test.txt
├── process_indicators.py    (العضو 2)
├── load_to_snowflake.py     (العضو 3 - الاسم لسه يتأكد)
├── dbt/                     (العضو 4 - لسه يتأكد)
├── analytics.sql / golden_cross.sql / signal_report.sql   (العضو 5)
├── run_analytics.py         (بينفذ ملفات الـ SQL على Snowflake)
├── raw/prices/<YYYY-MM-DD>/ (ناتج الـ extract)
└── curated/indicators/indicators.parquet   (ناتج PySpark)
```

## التشغيل
```bash
cd airflow
cp .env.example .env        # املا القيم (Fernet key وبيانات Snowflake)
docker compose build
docker compose up airflow-init
docker compose up -d
```
افتح http://localhost:8080 وسجل دخول بالمستخدم اللي في `.env`.

## تشغيل تجريبي
Trigger DAG w/ config من الـ UI: `sample_mode = 1` (بيستخدم `tickers_test.txt` وفترة 6 شهور).
```bash
docker compose exec airflow-scheduler airflow dags trigger stock_market_pipeline --conf '{"sample_mode": "1"}'
```

## ربط الـ Tasks بالسكريبتات
| Task | الأمر |
|---|---|
| extract_stock_data | `extract_prices.py --tickers-file ... --run-date <date> --output-dir raw/prices --period ...` |
| validate_raw_data | `validate_raw.py raw/prices/<date>` (بيرجّع exit 1 لو فيه مشاكل) |
| process_with_pyspark | `process_indicators.py --input-dir raw/prices/<date> --output-dir curated/indicators` |
| load_to_snowflake | `load_to_snowflake.py` |
| run_dbt_models | `dbt run` ثم `dbt test` |
| generate_sql_analytics | `run_analytics.py` |

`<date>` = تاريخ التشغيل بتوقيت نيويورك، وهو نفس اسم فولدر الـ Raw.
أي سكريبت لازم يرجّع exit code غير صفر عند الفشل. `validate_raw.py` اتعدل ليعمل كده، وبيقرا `SAMPLE_MODE` علشان يتخطى فحص عدد الملفات والصفوف في التشغيل التجريبي.

## Schedule
`30 18 * * 1-5` بتوقيت America/New_York (الاثنين-الجمعة بعد إغلاق البورصة).
**محدودية:** إجازات البورصة الرسمية مش مغطاة (تحسين مستقبلي: Timetable بتقويم NYSE).

## Retry وError Handling
- 3 محاولات بفاصل 5 دقايق مع exponential backoff.
- `execution_timeout` لكل Task.
- `set -euo pipefail` في كل أمر Bash.
- `on_failure_callback` بيسجل DAG/Task/Run ورابط اللوج.
- `max_active_runs=1` علشان مفيش تشغيلين متداخلين.

## Dependencies
الـ Tasks متسلسلة بـ `>>` وبقاعدة `all_success`، فأي مرحلة تفشل مرحلة بعدها بتبقى `upstream_failed` ومبتشتغلش.

## الاختبار
```bash
docker compose exec airflow-scheduler pytest /opt/airflow/project/airflow/tests -q
```

## Troubleshooting
- **`spark-submit` not found:** تأكد إن الـ image اتبنت (`docker compose build`) و pyspark اتثبت.
- **Java errors:** الـ Dockerfile بيثبت OpenJDK 17.
- **Permission denied على logs:** اضبط `AIRFLOW_UID` بنتيجة `id -u` على Linux.
- **dbt مش لاقي profile:** تأكد من `profiles.yml` جوه فولدر dbt واتاخد من متغيرات `SNOWFLAKE_*`.

## Checklist التسليم
- [ ] DAG Files
- [ ] Pipeline Configuration (docker-compose + .env.example)
- [ ] Scheduling Setup
- [ ] Screenshots: Graph View + Logs لتشغيل كامل ناجح
- [ ] Screenshot لحالة فشل (يوضح إن اللي بعده `upstream_failed`)
- [ ] Documentation (الملف ده)
