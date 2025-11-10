import logging
import uuid

import pendulum
from airflow.providers.standard.operators.python import get_current_context
from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="Asia/Seoul"),
    catchup=False,
    tags=["sample"],
)
def expand_sample_dag():
    airflow_logger = logging.getLogger("airflow.task")

    @task
    def get_multiple_data() -> list[dict]:
        dict_datas = [
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'leo001', 'user_name': 'Leonardo DiCaprio'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'brad002', 'user_name': 'Brad Pitt'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'tom003', 'user_name': 'Tom Hanks'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'will004', 'user_name': 'Will Smith'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'robert005', 'user_name': 'Robert Downey Jr.'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'johnny006', 'user_name': 'Johnny Depp'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'denzel007', 'user_name': 'Denzel Washington'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'morgan008', 'user_name': 'Morgan Freeman'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'matt009', 'user_name': 'Matt Damon'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'chris010', 'user_name': 'Chris Hemsworth'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'scarlett011', 'user_name': 'Scarlett Johansson'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'anne012', 'user_name': 'Anne Hathaway'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'emma013', 'user_name': 'Emma Stone'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'jennifer014', 'user_name': 'Jennifer Lawrence'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'natalie015', 'user_name': 'Natalie Portman'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'ryan016', 'user_name': 'Ryan Gosling'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'christian017', 'user_name': 'Christian Bale'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'hugh018', 'user_name': 'Hugh Jackman'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'samuel019', 'user_name': 'Samuel L. Jackson'},
            {'uuid': uuid.uuid4().hex.upper(), 'user_id': 'anthony020', 'user_name': 'Anthony Hopkins'},
        ]

        # https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/logging-monitoring/logging-tasks.html#grouping-of-log-lines
        airflow_logger.info(f"::group::# get_multiple_data log group")
        airflow_logger.info(f"dict_datas: {dict_datas}")
        airflow_logger.info(f"::endgroup::")

        return dict_datas

    @task(map_index_template="""{{ custom_expand_index }}""", pool='expand_pool')
    def process_user_data(dict_data: dict) -> dict:
        """
        사용자 데이터를 처리하는 함수.

        이 함수는 주어진 딕셔너리 데이터를 로그에 기록하고, 동일한 데이터를 반환합니다.
        또한 Airflow 컨텍스트에서 'custom_expand_index' 값을 설정하고, 관련된 정보를
        로깅 처리합니다.

        :param dict_data: 처리할 사용자 데이터
            - 'uuid': 사용자 고유 식별자를 포함하는 키.
            - 추가적인 데이터는 로깅을 통해 확인 가능.

        :return: 입력받은 dict_data를 그대로 반환
        :rtype: dict
        """

        context = get_current_context()
        context['custom_expand_index'] = dict_data['uuid']

        airflow_logger.info(f"::group::# process_user_data log group")
        airflow_logger.info(f"dict_data: {dict_data}")
        airflow_logger.info(f"::endgroup::")
        return dict_data

    process_user_data.expand(dict_data=get_multiple_data())


expand_sample_dag()
