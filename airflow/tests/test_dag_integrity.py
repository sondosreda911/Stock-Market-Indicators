from airflow.models import DagBag


def test_no_import_errors():
    bag = DagBag(dag_folder="dags", include_examples=False)
    assert not bag.import_errors, bag.import_errors


def test_task_order():
    bag = DagBag(dag_folder="dags", include_examples=False)
    dag = bag.get_dag("stock_market_pipeline")
    order = ["extract_stock_data", "validate_raw_data", "process_with_pyspark",
             "load_to_snowflake", "run_dbt_models", "generate_sql_analytics"]
    for up, down in zip(order, order[1:]):
        assert down in dag.get_task(up).downstream_task_ids
    assert dag.default_args["retries"] >= 1
