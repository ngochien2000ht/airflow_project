import logging
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import BranchPythonOperator
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator
from dags.common.process_utils import Processor


POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Relationship_Orgs/list_customer.xlsx"
PC_NAME = "chientn"


class CustomerProcessor(Processor):
    def check_data_input(self, **kwargs):
        checks = [
            # Check data input!
            {
                "query": f"""
                select * from raw."list_customer" 
                where (account_group_id = '' and account_group_name <> '') or (region_id = '' and region <> '') or (cus_group_id = '' and cus_group <> '')
                or (sales_channel_id = '' and sales_channel <> '') or (trading_format_id = '' and trading_format <> '') 
                or (orig_address <> '' and (ward_uuid = '' or district_uuid = '' or province_uuid = '') and country_uuid in ('loc_6b87efa7-f7bd-4b24-aced-79276f24f8b2',''));
                """,
                "message": "data input",
                "log_format": "data input"
            },
        ]
        self.check_and_log(checks)


    def release(self, **kwargs):
        logging.info("Releasing database connections")
        action = kwargs.get("action")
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
            result = self.give_data_into_queue(table_temp, schema_release, table_release, env, action,)
            logging.info(f"Created temporary table data for {env}")
            print(result[0][0])

            if result[0][0] == 'Done - data_release':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
            else:
                raise Exception("Failed to release data", result)

upload_customer_dag = BaseDAG(
    dag_id="customer",
    tags=["Partners"],
    description="Khách Hàng",
    params={
        "envs": Param(
            ["qc", "uat"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
        "action": Param(
            type="string",
            title="Action",
            description="Choose action to process",
            enum=["update", "insert"],
        ),
        "custom_field": Param(
            default=False,
            type="boolean",
            title="Release with custom field",
            description="Choose to release with custom field or not",
        ),
    },
).get_dag()

Extract_Data_Customer = ExcelToPostgresOperator(
    task_id="Extract_Data_Customer",
    excel_path=EXCEL_PATH,
    sheet_name="Cus_list",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="list_customer",
    schema="raw",
    dag=upload_customer_dag,
)

with TaskGroup(
    group_id="Transform_Data_Customer",
    dag=upload_customer_dag,
) as Transform_Data_Customer:
    
    t1 = CustomPostgresOperator(
        task_id="Process_Customer",
        sql_file_path="scripts/partners/list_customer_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=upload_customer_dag,
    )

    t2 = PythonOperator(
        task_id="Check_data_orgnew",
        python_callable=CustomerProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=upload_customer_dag,
    )

    t3 = CustomPostgresOperator(
        task_id="Insert_data_Customer",
        sql_file_path="scripts/partners/list_customer_insert_data.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=upload_customer_dag,
    )

    t1 >> t2 >> t3

Extract_Data_Custom_Field = ExcelToPostgresOperator(
    task_id="Extract_Data_CF",
    excel_path=EXCEL_PATH,
    sheet_name="custom_field",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="custom_field",
    schema="raw",
    dag=upload_customer_dag,
)

# Transform_Data_Custom_Field = CustomPostgresOperator(
#     task_id="Process_data_custom_field",
#     sql_file_path="scripts/partners/custom_field.sql",
#     postgres_conn_id=POSTGRES_HS_CONN_ID,
#     autocommit=True,
#     params={
#         "table_raw": "list_customer",
#         "table_relationship": "orgs_customer_fields",
#     },
#     dag=upload_customer_dag,
# )

# Load_Data_Customer = PythonOperator(
#     task_id="Load_Data_Customer",
#     python_callable=CustomerProcessor(POSTGRES_HS_CONN_ID).release,
#     op_kwargs={
#         "envs": "{{ params.envs }}",
#         "action": "{{ params.action }}",
#         "table_temp": f"orgs_relationship.release_indirect_customer_temp_release",
#         "schema_release": "customer",
#         "table_release": "customer",
#         "loader_type_name": "org-customer",
#     },
#     dag=upload_customer_dag,
# )

# # Tạo các dummy operators cho cả hai paths
# custom_field_start = DummyOperator(
#     task_id='custom_field_path_start',
#     dag=upload_customer_dag
# )

# normal_path_start = DummyOperator(
#     task_id='normal_path_start',
#     dag=upload_customer_dag
# )

# # Tạo join point trước Transform_Data_Procurement
# join_before_transform = DummyOperator(
#     task_id='join_before_transform',
#     trigger_rule='none_failed',
#     dag=upload_customer_dag
# )

# def branch_func(**context):
#     if context['params']['custom_field']:
#         return "custom_field_path_start"
#     return "normal_path_start"

# # Branch operator
# branch_task = BranchPythonOperator(
#     task_id='branch_task',
#     python_callable=branch_func,
#     provide_context=True,
#     dag=upload_customer_dag
# )

# # Định nghĩa các task dependencies

# # 1. Branch task điều hướng đến các paths
# branch_task >> [custom_field_start, normal_path_start]

# # 2. Path với custom field
# Extract_Data_Customer >> custom_field_start
# Extract_Data_Custom_Field >> custom_field_start
# custom_field_start >> Transform_Data_Custom_Field
# Transform_Data_Custom_Field >> join_before_transform

# # 3. Path không có custom field
# Extract_Data_Customer >> normal_path_start
# normal_path_start >> join_before_transform

# # 4. Common path sau join
# join_before_transform >> Transform_Data_Customer
# Transform_Data_Customer >> Load_Data_Customer
