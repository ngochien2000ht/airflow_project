from datetime import datetime, timedelta
from airflow.sensors.time_delta import TimeDeltaSensor
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.models.param import Param
import os
import glob
import logging
from airflow.operators.bash import BashOperator
from common.base_dag import BaseDAG
from plugins.operators import CSVToPostgresOperator, CustomPostgresOperator
from organization.hotfix_org import NewOrgProcessor

yesterday = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
DATA_ORG_CRAWL = f"/opt/airflow/company_scraper/output/processed/taxcode-{yesterday}.csv"

def clean_old_data(**kwargs):
    folder_path = "/opt/airflow/company_scraper/output/processed"
    pattern = os.path.join(folder_path, "taxcode*.csv")
    
    for file_path in glob.glob(pattern):
        try:
            os.remove(file_path)
            logging.info(f"Deleted file: {file_path}")
        except Exception as e:
            logging.error(f"Error deleting file {file_path}: {str(e)}")


neworgs_daily_dag = BaseDAG(
    dag_id="neworg_request",
    tags=["Organizations","Crawl","SSI"],
    description="Doanh nghiệp đẩy theo taxcode",
    params={
        "envs": Param(
            ["qc"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
        "tax_code": Param(
            type="string",
            title="Taxcode of Organization",
            description="""Các Taxcode cách nhau bằng , hoặc ;""",
        )
    },
).get_dag()

Clean_Old_Data = PythonOperator(
    task_id = 'Clean_Old_Data',
    python_callable = clean_old_data,
    dag = neworgs_daily_dag,
)

Crawl_Data_NewOrgs_Request = BashOperator(
    task_id="Crawl_Data_NewOrgs_Request",
    bash_command="""    
        cd /opt/airflow/company_scraper/ &&
        scrapy crawl taxcode -a tax_codes={{ params.tax_code }}
        """,
    dag=neworgs_daily_dag,
)

Wait_process = TimeDeltaSensor(
    task_id='Wait_process',
    delta=timedelta(seconds=30),
    dag=neworgs_daily_dag,
)

Extract_Data_NewOrgs_Request = CSVToPostgresOperator(
    task_id="Extract_Data_NewOrgs_Request_Daily",
    csv_path=DATA_ORG_CRAWL,
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="org_request",
    schema="data_crawl",
    dag=neworgs_daily_dag,
)

with TaskGroup(
    group_id="Transform_Data_NewOrgs_Request",
    dag=neworgs_daily_dag,
) as Transform_Data_NewOrgs_Request:
    
    t1 = CustomPostgresOperator(
        task_id="Process_NewOrgs_Request",
        sql_file_path="scripts/organization/neworgs_request.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={
            "tax_code": "{{ params.tax_code }}",
            },
        autocommit=True,
        dag=neworgs_daily_dag,
    )

    t3 = CustomPostgresOperator(
        task_id="Insert_data_neworg",
        sql_file_path="scripts/organization/hotfix_org_into_data_request.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=neworgs_daily_dag,
    )

    t1 >> t3

Load_Data_NewOrgs_Request = PythonOperator(
    task_id="Load_Data_NewOrgs_Request",
    python_callable=NewOrgProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "table_temp": f"raw.org_release_temp",
        "schema_release": "hot_fix",
        "table_release": "organization",
        "loader_type_name": "organization",
    },
    dag=neworgs_daily_dag,
)

Clean_Old_Data >> Crawl_Data_NewOrgs_Request >> Wait_process >> Extract_Data_NewOrgs_Request >> Transform_Data_NewOrgs_Request >> Load_Data_NewOrgs_Request