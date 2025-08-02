import logging
from datetime import datetime
from typing import List, Optional
from airflow.operators.python import PythonOperator
from airflow.providers.sftp.operators.sftp import SFTPOperator
from airflow.models.param import Param
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from common.process_utils import Processor
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/opt/airflow/templates/product/Packing_Unit.xlsx"
PC_NAME = "chientn"
EXCEL_NAME = "Packing_Unit.xlsx"
FOLDER_NAME = "product"

class PackingUnitProcessor(Processor):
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

            if result[0][0] == 'Done - data_release':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
            else:
                raise Exception("Failed to release data", result)

additional_args={
    'expected_filename': EXCEL_NAME,
    'folder_template': FOLDER_NAME,
}

packing_unit_product_dag = BaseDAG(
    dag_id="packing_unit_product",
    tags=["Products"],
    description="Đơn Vị Đóng Gói",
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

Extract_Data_PackingUnit = ExcelToPostgresOperator(
    task_id="Extract_Data_PackingUnit",
    excel_path=EXCEL_PATH,
    sheet_name="packing_unit",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="packing_unit",
    schema="raw",
    dag=packing_unit_product_dag,
)

Transform_Data_PackingUnit = CustomPostgresOperator(
    task_id="Process_Data_PackingUnit",
    sql_file_path="scripts/products/packing_unit.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    params={"pc_name": PC_NAME},
    autocommit=True,
    dag=packing_unit_product_dag,
)

Load_Data_PackingUnit = PythonOperator(
    task_id="Load_Data_PackingUnit",
    python_callable=PackingUnitProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "action": "{{ params.action }}",
        "table_temp": f"raw.release_packing_unit_temp",
        "schema_release": "release_product",
        "table_release": "org_setting",
        "loader_type_name": "org-settings",
    },
    dag=packing_unit_product_dag,
)

Extract_Data_PackingUnit >> Transform_Data_PackingUnit >> Load_Data_PackingUnit