import logging
import random

from airflow.sdk import Metadata, asset


@asset(uri='x-sample://sample', name='sample_asset', schedule=None)
def emit_sample_asset(self):
    """
    임의의 숫자와 완료 상태를 포함한 메타데이터를 생성 및 전달하는 함수.

    이 함수는 Airflow의 태스크 로깅을 위해 로그 그룹을 생성한 뒤,
    `randnum` 필드에 1에서 100 사이의 무작위 정수와 완료 상태를 포함하는 추가 메타데이터를 생성하고
    이를 `yield Metadata`를 통해 전달합니다. 작업 완료 후, 추가 메타데이터를 로깅하며, 로깅 그룹 또한 종료합니다.

    :param self: 현재 함수가 속한 클래스 객체.
    :return: `Metadata` 객체의 인스턴스를 생성하여 반환. 이 객체는 자산과
        추가 메타데이터를 포함.
    """
    airflow_logger = logging.getLogger("airflow.task")
    airflow_logger.info(f"::group::# emit_asset_task log group")

    extra = {
        'is_done': True,
        'randnum': random.randint(1, 100)
    }
    yield Metadata(asset=self, extra=extra)

    airflow_logger.info(f"Asset extra: {extra}")
    airflow_logger.info(f"::endgroup::")

