import logging
from datetime import datetime
from typing import List, Optional
import os
import pandas as pd
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from common.base_dag import BaseDAG
from common.process_utils import Processor
from plugins.operators import  CustomPostgresOperator

POSTGRES_HS_CONN_ID = "pg_standardized"
EXCEL_PATH = "/opt/airflow/templates/Release_Terms/List_of_Payment_Method.xlsx"

def export_data():
    query = f"""SELECT * FROM raw."Template_Hotfix_clean_address";"""
    filename = "clean_org.xlsx"
    path_folder = '/opt/airflow/templates/organization/export_data'
    path_file = os.path.join(path_folder, filename)  

    operations = Processor(POSTGRES_HS_CONN_ID)
    data = operations.execute_query(query,fetch=True, headers=True)
    new_df = pd.DataFrame(data[1:], columns=data[0]) 

    if not os.path.exists(path_folder):
        os.makedirs(path_folder)

    new_df.to_excel(path_file, sheet_name = "clean_org", index=False)
    
cleansing_org_dag = BaseDAG(
    dag_id="cleansing_org",
    tags=["Organizations"],
    description="Xử lý chuẩn hóa organizations",
    params={
        "source": Param(
            type=["string","null"],
            title="Source",
            description="Fill link Jira ticket",
        ),
        "condition": Param(
            type="string",
            title="Month",
            description="The month crawled data. Format: YYYYMM",
        )
    },
).get_dag()

Cleansing_Data_Org = CustomPostgresOperator(
    task_id="Cleansing_Data_Org",
    sql_file_path="scripts/organization/cleansing_org.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    params={"source": "{{ params.source }}", "condition": "{{ params.condition }}"},
    autocommit=True,
    dag=cleansing_org_dag,
)

Export_Data = PythonOperator(
    task_id="Export_Data",
    python_callable=export_data,
    dag=cleansing_org_dag,
    provide_context=True,
)

Cleansing_Data_Org >> Export_Data