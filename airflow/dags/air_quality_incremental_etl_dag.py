import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"


def on_failure_alert(context):
    """Log an alert when a task permanently fails."""
    ti = context["task_instance"]

    logging.error(
        f"[ALERT] Task '{ti.task_id}' "
        f"in DAG '{ti.dag_id}' failed "
        f"(run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 12, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="air_quality_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "air_quality", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.air_quality_raw
            WHERE record_inserted_at > (
                SELECT greatest(
                    (SELECT max(raw_record_inserted_at)
                     FROM storage.air_quality_clean),
                    (SELECT max(raw_record_inserted_at)
                     FROM staging.air_quality_errors)
                )
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
        soft_fail=True,
        do_xcom_push=True,
    )


    @task_group(group_id="load_group")
    def load_group():

        # Determine the upper boundary of the increment
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT max(record_inserted_at) AS max_raw_inserted_at
                FROM staging.air_quality_raw
                WHERE record_inserted_at > (
                    SELECT greatest(
                        (SELECT max(raw_record_inserted_at)
                         FROM storage.air_quality_clean),
                        (SELECT max(raw_record_inserted_at)
                         FROM staging.air_quality_errors)
                    )
                )
            """,
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            # Extract the upper boundary from XCom

            xcom_result = ti.xcom_pull(
                task_ids="load_group.get_max_raw_inserted_at"
            )

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = (
                    xcom_result[0][0]
                    if isinstance(xcom_result[0], (list, tuple))
                    else xcom_result[0]
                )
            else:
                max_raw_time_raw = xcom_result

            # Convert to datetime if the result is a string

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.fromisoformat(max_raw_time_raw)
            else:
                max_raw_time = max_raw_time_raw

            max_target_time = hook.get_first(
                """
                SELECT max(raw_record_inserted_at)
                FROM storage.air_quality_clean
                """
            )[0]

            max_target_time = max_target_time or datetime(1970, 1, 1)

            rows_before = hook.get_first(
                "SELECT count() FROM storage.air_quality_clean"
            )[0]

            param1 = max_target_time.strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]

            param2 = max_raw_time.strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]

            insert_sql = f"""
                INSERT INTO storage.air_quality_clean
                (
                    sensor_id,
                    sensor_name,
                    utm_x,
                    utm_y,
                    magnitude_id,
                    magnitude_name,
                    entry_date,
                    value,
                    is_interpolated,
                    raw_record_inserted_at
                )
                SELECT
                    sensor_id,
                    sensor_name,
                    utm_x,
                    utm_y,
                    magnitude_id,
                    magnitude_name,
                    entry_date,
                    value,
                    is_interpolated,
                    '{param2}' AS raw_record_inserted_at
                FROM staging.air_quality_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM storage.air_quality_clean"
            )[0]

            inserted_rows = rows_after - rows_before

            logging.info(
                f"Inserted valid records: {inserted_rows}"
            )

            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:

            hook = ClickHouseHook(
                clickhouse_conn_id=CLICKHOUSE_CONN_ID
            )

            ti = kwargs["ti"]

            # Extract the upper boundary from XCom

            xcom_result = ti.xcom_pull(
                task_ids="load_group.get_max_raw_inserted_at"
            )

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = (
                    xcom_result[0][0]
                    if isinstance(xcom_result[0], (list, tuple))
                    else xcom_result[0]
                )
            else:
                max_raw_time_raw = xcom_result

            # Convert to datetime if the result is a string

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.fromisoformat(max_raw_time_raw)
            else:
                max_raw_time = max_raw_time_raw

            max_target_time = hook.get_first(
                """
                SELECT max(raw_record_inserted_at)
                FROM staging.air_quality_errors
                """
            )[0]

            max_target_time = max_target_time or datetime(1970, 1, 1)

            rows_before = hook.get_first(
                "SELECT count() FROM staging.air_quality_errors"
            )[0]

            param1 = max_target_time.strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]

            param2 = max_raw_time.strftime(
                "%Y-%m-%d %H:%M:%S.%f"
            )[:-3]

            insert_sql = f"""
                INSERT INTO staging.air_quality_errors
                (
                    sensor_id,
                    sensor_name,
                    utm_x,
                    utm_y,
                    magnitude_id,
                    magnitude_name,
                    entry_date,
                    value,
                    is_interpolated,
                    _message_timestamp,
                    raw_record_inserted_at,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    error_reason
                )
                SELECT
                    sensor_id,
                    sensor_name,
                    utm_x,
                    utm_y,
                    magnitude_id,
                    magnitude_name,
                    entry_date,
                    value,
                    is_interpolated,
                    _message_timestamp,
                    raw_record_inserted_at,
                    _topic,
                    _partition,
                    _offset,
                    _error,
                    _raw_message,
                    error_reason
                FROM staging.air_quality_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM staging.air_quality_errors"
            )[0]

            inserted_errors = rows_after - rows_before

            logging.info(
                f"Inserted error records: {inserted_errors}"
            )

            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()

        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": get_max_raw_inserted_at,
        }

    @task(task_id="check_results")
    def check_results(valid_rows: int, error_rows: int) -> dict:

        summary = {
            "inserted_rows": valid_rows,
            "inserted_errors": error_rows,
        }

        logging.info(f"ETL results: {summary}")

        return summary

    @task(task_id="notify")
    def notify(summary: dict):

        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning(
                "No new records were processed."
            )
        else:
            logging.info(
                f"[SUCCESS] ETL completed: {summary}"
            )

    load_result = load_group()

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"]
    wait_for_new_raw_data >> load_result["valid"]
    wait_for_new_raw_data >> load_result["errors"]

    check_task = check_results(
        load_result["valid"],
        load_result["errors"],
    )

    notify(check_task)
