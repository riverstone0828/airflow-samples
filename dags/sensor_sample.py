import logging
import random

import pendulum
from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="Asia/Seoul"),
    catchup=False,
    tags=["sample"],
)
def sensor_sample_dag():

    airflow_logger = logging.getLogger("airflow.task")
    @task.sensor(poke_interval=10, mode="reschedule", timeout=600,)
    def sample_sensor_task():
        number = random.randint(1, 100)
        airflow_logger.info(f"::group::# sample_sensor_task log group")
        airflow_logger.info(f"random number: {number}")
        is_multiple = number % 5 == 0
        airflow_logger.info(f"is_multiple: {is_multiple}")
        airflow_logger.info(f"::endgroup::")

        return is_multiple

    @task
    def post_task():
        airflow_logger.info(f"::group::# post_task log group")
        airflow_logger.info(f"sensor pass!!")
        airflow_logger.info(f"::endgroup::")

    sample_sensor_task() >> post_task()

sensor_sample_dag()