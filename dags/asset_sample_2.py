import logging

import pendulum
from airflow import Asset
from airflow.sdk import dag, task, Metadata, get_current_context

sample_asset = Asset(name='sample_asset', uri='x-sample://sample')

@dag(
    schedule=[sample_asset],
    start_date=pendulum.datetime(2021, 1, 1, tz="Asia/Seoul"),
    catchup=False,
    tags=["sample"],
)
def asset_sample_dag():
    airflow_logger = logging.getLogger("airflow.task")

    @task(inlets=[sample_asset])
    def emit_asset_task():
        """
        emit_asset_task를 실행하여 특정 컨텍스트의 상세 정보를 로깅 및 처리를
        수행하는 함수입니다.

        이 함수는 Airflow의 태스크 컨텍스트를 가져와 `triggering_asset_events` 및
        해당 이벤트의 세부정보(`extra`)를 로그로 기록합니다.

        :raises KeyError: triggering_asset_events 또는 특정 키에 접근할 때 해당
            키가 존재하지 않을 경우 발생될 수 있습니다.

        :return: None
        """
        context = get_current_context()
        airflow_logger.info(f"::group::# emit_asset_task log group")
        airflow_logger.info(f"context: {context}")

        triggering_asset_events = context['triggering_asset_events']
        airflow_logger.info(f"triggering_asset_events: {triggering_asset_events}")

        extra = triggering_asset_events[sample_asset][-1].extra
        airflow_logger.info(f"extra: {extra}")


        airflow_logger.info(f"::endgroup::")

    emit_asset_task()

asset_sample_dag()
