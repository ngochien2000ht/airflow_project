import time
import os
import glob
import logging
import pandas as pd
from datetime import datetime, timedelta
from airflow.sensors.time_delta import TimeDeltaSensor
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import TaskInstance
from airflow.models.param import Param
from airflow.utils.dates import days_ago
from airflow.operators.bash import BashOperator
from common.base_dag import BaseDAG
from plugins.operators import CSVToPostgresOperator, CustomPostgresOperator
from organization.hotfix_org import NewOrgProcessor
from common.release_utils import BlueskyOperations

_yesterday = (datetime.now() - timedelta(days=1))
yesterday = _yesterday.strftime("%Y-%m-%d")
month = _yesterday.strftime("%Y%m")

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
BASE_PATH = "/opt/airflow/company_scraper/company_scraper"
SCRAPER_DIR = f"cd {BASE_PATH} &&"
PROCESSED_PATH = os.path.join(BASE_PATH, "output", "processed")
# DATA_ORG_CRAWL = os.path.join(PROCESSED_PATH, f"org_daily-{yesterday}.csv")
DATA_ORG_CRAWL = os.path.join(PROCESSED_PATH, f"data.csv")
DATA_ORG_CRAWL_MST = os.path.join(PROCESSED_PATH, f"masothue-{yesterday}.csv")
utc_timezone = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

class NewOrgsDailyProcessor(NewOrgProcessor):  
    def export_data_daily(self, **kwargs):   
        filename = f"neworgs_{month}.xlsx"
        foldername = 'neworgs'
        query = f"""
            select  link_crawling, name_crawling, company_type_crawling,name,
                    org_parent_name, trading_name, owner_direct, tax_code, phone, email,website,
                    main_vsic_code_2018, industry_code,date_of_establishment, address1_crawling, street, ward,district,province
            from raw."Template_Hotfix_clean_address"

        """
        self.export_excel_datacrawl(query, filename, foldername)

def reload_bs_id():
    time.sleep(900)
    connection = BlueskyOperations(POSTGRES_HS_CONN_ID)
    connection.update_bs_id_null(utc_timezone,'hot_fix','organization')

def check_address(ti, **kwargs):
    df = pd.read_csv(DATA_ORG_CRAWL)
    taxcodes = df[df['address'].str.count(';') < 3]['tax_code'].dropna().astype(str).str.cat(sep=',')
    print(taxcodes)
    ti.xcom_push(key='tax_codes', value=taxcodes)

def clean_old_data(**kwargs):
    folder_path = "/opt/airflow/company_scraper/output/processed"
    pattern = os.path.join(folder_path, "masothue*.csv")
    
    for file_path in glob.glob(pattern):
        try:
            os.remove(file_path)
            logging.info(f"Deleted file: {file_path}")
        except Exception as e:
            logging.error(f"Error deleting file {file_path}: {str(e)}")

def update_address_for_org(**kwargs):
    df_a = pd.read_csv(DATA_ORG_CRAWL)
    df_b = pd.read_csv(DATA_ORG_CRAWL_MST)

    df_b = df_b[['tax_code', 'address']].dropna(subset=['tax_code'])
    df_updated = df_a.merge(df_b, on='tax_code', how='left', suffixes=('', '_from_b'))
    df_updated['address'] = df_updated['address_from_b'].combine_first(df_updated['address'])
    df_updated.drop(columns=['address_from_b'], inplace=True)
    df_updated.to_csv(DATA_ORG_CRAWL, index=False)


                  
additional_args = {
    'start_date':days_ago(1),
    'catchup':False,
                   }

neworgs_daily_dag = BaseDAG(
    dag_id="neworgs_daily",
    tags=["Organizations","Crawl"],
    description="Doanh nghiệp mới thành lập mỗi ngày",
    schedule_interval="0 19 * * *",
    additional_default_args=additional_args,
    params={
        "envs": Param(
            ["qc"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
    },
).get_dag()

# Save_List_Proxy = BashOperator(
#     task_id="Save_List_Proxy",
#     bash_command="python3 /opt/airflowcompany_scraper/company_scraper/spiders/get_proxy.py",
#     dag=neworgs_daily_dag,
# )

# Crawl_Data_NewOrgs = BashOperator(
#     task_id="Crawl_Data_NewOrgs",
#     bash_command=f"{SCRAPER_DIR} scrapy crawl org_daily",
#     dag=neworgs_daily_dag,
# )

# Wait_process = TimeDeltaSensor(
#     task_id='Wait_process',
#     delta=timedelta(seconds=90),
#     dag=neworgs_daily_dag,
# )

# Check_address = PythonOperator(
#         task_id="Check_address",
#         python_callable=check_address,
#         provide_context=True,
#         dag=neworgs_daily_dag,
# )

# Clean_Old_Data = PythonOperator(
#     task_id = 'Clean_Old_Data',
#     python_callable = clean_old_data,
#     dag = neworgs_daily_dag,
# )

# Crawl_from_masothue = BashOperator(
#     task_id="Crawl_from_masothue",
#     bash_command=(
#         f"{SCRAPER_DIR}"
#         "scrapy crawl masothue -a tax_codes=1702317786,{{ ti.xcom_pull(task_ids='Check_address', key='tax_codes') }}"
#     ),
#     dag=neworgs_daily_dag,
# )

# Update_address_for_org = PythonOperator(
#     task_id = 'Update_address_for_org',
#     python_callable = update_address_for_org,
#     dag = neworgs_daily_dag,
# )

Extract_Data_NewOrgs = CSVToPostgresOperator(
    task_id="Extract_Data_NewOrgs_Daily",
    csv_path=DATA_ORG_CRAWL,
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="org_new",
    schema="data_crawl",
    dag=neworgs_daily_dag,
)

# with TaskGroup(
#     group_id="Transform_Data_NewOrgs",
#     dag=neworgs_daily_dag,
# ) as Transform_Data_NewOrgs:
    
#     t1 = CustomPostgresOperator(
#         task_id="Process_NewOrgs",
#         sql_file_path="scripts/organization/neworgs_daily.sql",
#         postgres_conn_id=POSTGRES_HS_CONN_ID,
#         params={
#             "yesterday": f'{yesterday}',
#             },
#         autocommit=True,
#         dag=neworgs_daily_dag,
#     )

#     t2 = PythonOperator(
#         task_id="Check_data_orgnew",
#         python_callable=NewOrgsDailyProcessor(POSTGRES_HS_CONN_ID).check_data_input,
#         provide_context=True,
#         dag=neworgs_daily_dag,
#     )

#     # t3 = CustomPostgresOperator(
#     #     task_id="Insert_data_neworg",
#     #     sql_file_path="scripts/organization/hotfix_org_into_data.sql",
#     #     postgres_conn_id=POSTGRES_HS_CONN_ID,
#     #     params={"table": "Template_Hotfix"},
#     #     autocommit=True,
#     #     dag=neworgs_daily_dag,
#     # )

#     t1 >> t2 #>> t3


# Load_Data_NewOrgs = PythonOperator(
#     task_id="Load_Data_NewOrgs",
#     python_callable=NewOrgsDailyProcessor(POSTGRES_HS_CONN_ID).release,
#     op_kwargs={
#         "envs": "{{ params.envs }}",
#         "table_temp": f"raw.org_release_temp",
#         "schema_release": "hot_fix",
#         "table_release": "organization",
#         "loader_type_name": "organization",
#     },
#     dag=neworgs_daily_dag,
# )

# def check_loaded():
#     task_instance = TaskInstance.find_latest_task_instance(
#         dag_id='parallel_workflow',
#         task_id='check_status'
#     )
    
#     if task_instance and task_instance.state == 'success':
#         return None 
#     return 'reload_bs_id'

# check_status = BranchPythonOperator(
#     task_id='check_status',
#     python_callable=check_loaded,
#     dag=neworgs_daily_dag,
#     trigger_rule='all_success',
# )

# Reload_bs_id = PythonOperator(
#     task_id='reload_bs_id',
#     python_callable=reload_bs_id,
#     dag=neworgs_daily_dag
# )

# Crawl_Data_NewOrgs >> Wait_process >> Check_address >> Clean_Old_Data >> Crawl_from_masothue >> Update_address_for_org
# Update_address_for_org >> Extract_Data_NewOrgs >> Transform_Data_NewOrgs # >> Load_Data_NewOrgs
# # Transform_Data_NewOrgs >> check_status >> Reload_bs_id