import logging
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator
from dags.common.process_utils import Processor


POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Relationship_Orgs/list_supplier.xlsx"
PC_NAME = "chientn"


class SupplierProcessor(Processor):
    def check_data_input(self, **kwargs):
        checks = [
            # Check data input!
            # {
            #     "query": f"""
            #         select * 
            #         from raw."list_supplier" 
            #         where (orig_address <> '' and (ward_uuid = '' or district_uuid = '' or province_uuid = '') and country_uuid = 'loc_6b87efa7-f7bd-4b24-aced-79276f24f8b2');
            #     """,
            #     "message": "data input",
            #     "log_format": "data input"
            # },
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

upload_supplier_dag = BaseDAG(
    dag_id="supplier",
    tags=["Partners"],
    description="Nhà cung cấp",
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
    },
).get_dag()

Extract_Data_Supplier = ExcelToPostgresOperator(
    task_id="Extract_Data_Supplier",
    excel_path=EXCEL_PATH,
    sheet_name="Sup_list",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="list_supplier",
    schema="raw",
    dag=upload_supplier_dag,
)

with TaskGroup(
    group_id="Transform_Data_Supplier",
    dag=upload_supplier_dag,
) as Transform_Data_Supplier:
    
    t1 = CustomPostgresOperator(
        task_id="Process_supplier",
        sql_file_path="scripts/partners/list_supplier_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=upload_supplier_dag,
    )

    t2 = PythonOperator(
        task_id="Check_data_orgnew",
        python_callable=SupplierProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=upload_supplier_dag,
    )

    t3 = CustomPostgresOperator(
        task_id="Insert_data_supplier",
        sql_file_path="scripts/partners/list_supplier_insert_data.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=upload_supplier_dag,
    )

    t1 >> t2 >> t3


# Load_Data_Supplier = PythonOperator(
#     task_id="Load_Data_Supplier",
#     python_callable=SupplierProcessor(POSTGRES_HS_CONN_ID).release,
#     op_kwargs={
#         "envs": "{{ params.envs }}",
#         "action": "{{ params.action }}",
#         "table_temp": f"orgs_relationship.release_vendor_release_temp",
#         "schema_release": "vendor",
#         "table_release": "vendor",
#         "loader_type_name": "org-vendor",
#     },
#     dag=upload_supplier_dag,
# )

Extract_Data_Supplier #>> Transform_Data_Supplier# >> Load_Data_Supplier