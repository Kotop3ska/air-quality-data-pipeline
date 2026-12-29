import json
import logging
from datetime import datetime
from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "air_quality_stream"


with DAG(
    dag_id="air_quality_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule_interval="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["final_project", "kafka", "deferrable"],
) as dag:

    # Asynchronously wait for Kafka messages
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="air_quality_callbacks.check_kafka_message",
        commit_offset=False,
        poll_timeout=5,
        poll_interval=10,
    )

    # Consume a control microbatch from Kafka
    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="air_quality_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=100000,
        max_batch_size=1000,
        poll_timeout=1.0,
    )

    # Trigger the incremental ETL DAG
    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="air_quality_incremental_etl_dag",
        wait_for_completion=False,
        # poke_interval=10,
        # deferrable=True,
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl_dag
