import logging
import os
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.time_delta import TimeDeltaSensor
from airflow.models.param import Param
from airflow.utils.dates import days_ago
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import CSVToPostgresOperator, CustomPostgresOperator
from common.process_utils import Processor

yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
current_month =  (datetime.now() - timedelta(days=1)).strftime("%Y%m")

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
DATA_ORG_CRAWL = f"/opt/airflow/company_scraper/output/processed/dissolution_{yesterday}.csv"

class DissolutionDailyProcessor(Processor):
    def give_data_into_queue_org(self, table_temp, env):
        queries = [
            f"SELECT raw.release_envir('{table_temp}', '{env}', 'update');",
            f"SELECT raw.org_infor_release_final('bluesky_release', 'organization');"
        ]
        for query in queries:
            result = self.execute_query(query, fetch=True)
            if result and query == queries[-1]:
                return result
        return None

    def release(self, **kwargs):
        logging.info("Releasing database connections")

        table_temp = kwargs.get("table_temp")
        schema_release = kwargs.get("schema_release")
        table_release = kwargs.get("table_release")
        loader_type_name = kwargs.get("loader_type_name")
        utc_timezone = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        count_check_data = f"""
            SELECT    COUNT(*)
            FROM      {table_temp};       
        """
        count_check_data = self.execute_query(count_check_data, fetch=True)[0][0]
        logging.info(f"Amount of data: {count_check_data}")

        for env in kwargs["params"]["envs"]:
            result = self.give_data_into_queue_org(table_temp, env)
            logging.info(f"Created temporary table data for {env}")
            print(result[0][0])

            if result[0][0] == 'Done - org_infor_release_final':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
            else:
                raise Exception("Failed to release data", result)
    
    def export_data(self, **kwargs):   
        filename = f"dissolution_{yesterday}.xlsx"
        foldername = 'dissolution'
        query = f"""
            select * from raw."Template_Dissolution"
        """

        self.export_excel_datacrawl(query, filename, foldername)


additional_args = {
    'start_date':days_ago(1),
    'catchup':False,
                   }

dissolution_daily_dag = BaseDAG(
    dag_id="dissolution_daily",
    tags=["Organizations","Crawl"],
    description="Doanh nghiệp giải thể mỗi ngày",
    schedule_interval="0 18 * * *",
    additional_default_args=additional_args,
    params={
        "envs": Param(
            ["qc", "uat"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
    },
).get_dag()

Crawl_Data_Dissolution = BashOperator(
    task_id="Crawl_Data_Dissolution",
    bash_command="""
        cd /opt/airflow/company_scraper/ &&
        scrapy crawl dissolution
    """,
    dag=dissolution_daily_dag,
)

Wait_process = TimeDeltaSensor(
    task_id='Wait_process',
    delta=timedelta(seconds=90),
    dag=dissolution_daily_dag,
)

Extract_Data_Dissolution = CSVToPostgresOperator(
    task_id="Extract_Data_Dissolution_Daily",
    csv_path=DATA_ORG_CRAWL,
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="org_dissolution",
    schema="data_crawl",
    dag=dissolution_daily_dag,
)

Transform_Data_Dissolution = CustomPostgresOperator(
    task_id="Process_Dissolution",
    sql_file_path="scripts/organization/dissolution_daily.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    params={
        "yesterday": f'{yesterday}',
        },
    autocommit=True,
    dag=dissolution_daily_dag,
)

Export_Data_Dissolution = PythonOperator(
    task_id="Export_Data_Dissolution",
    python_callable=DissolutionDailyProcessor(POSTGRES_HS_CONN_ID).export_data,
    dag=dissolution_daily_dag,
)

Load_Data_Dissolution = PythonOperator(
    task_id="Load_Data_Dissolution",
    python_callable=DissolutionDailyProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "table_temp": f"raw.org_release_temp",
        "schema_release": "hot_fix",
        "table_release": "organization",
        "loader_type_name": "organization",
    },
    dag=dissolution_daily_dag,
)

Crawl_Data_Dissolution >> Wait_process >> Extract_Data_Dissolution >> Transform_Data_Dissolution >> [Load_Data_Dissolution, Export_Data_Dissolution]