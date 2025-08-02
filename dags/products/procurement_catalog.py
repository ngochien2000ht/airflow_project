import logging
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from common.process_utils import Processor
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Product/Product_Merged.xlsx"
PC_NAME = "chientn"
EXCEL_NAME = "Product_Merged.xlsx"
FOLDER_NAME = "product"


class ProductProcessor(Processor):
    def check_data_input(self, **context):
        checks = [
            # Check variants uuid
            {
                "query": f"""
                    SELECT    DISTINCT variant_uuid, org_owner_name
                    FROM      raw.{PC_NAME}_org_procurement_temp
                    GROUP BY  variant_uuid, org_owner_name
                    HAVING    COUNT(variant_uuid) > 1;
                """,
                "message": "product variants",
                "log_format": "variant_uuid: {0}, org_owner_name: {1}"
            },
            # Check master uuid and inventory uom
            {
                "query": f"""
                    SELECT prod_uom_master_uuid, inventory_uom_id, inventory_uom
                    FROM raw.{PC_NAME}_org_procurement_temp
                    WHERE
                    CASE
                        WHEN POSITION(';' IN prod_uom_master_uuid) > 0 THEN
                        SUBSTRING(prod_uom_master_uuid FROM 1 FOR POSITION(';' IN prod_uom_master_uuid) - 1)
                        ELSE
                        prod_uom_master_uuid
                    END <> inventory_uom_id;
                """,
                "message": "UOM",
                "log_format": "UOM master UUID: {0}, inventory UOM: {2}"
            }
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

procurement_catalog_dag = BaseDAG(
    dag_id="procurement_catalog",
    tags=["Products"],
    description="Sản Phẩm Mua",
    additional_default_args=additional_args,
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
            description="Choose to release procurement with custom field or not",
        ),
    },
).get_dag()

Extract_Data_Procurement = ExcelToPostgresOperator(
    task_id="Extract_Data_Procurement",
    excel_path=EXCEL_PATH,
    sheet_name="procurement",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="procurement_product",
    schema="raw",
    dag=procurement_catalog_dag,
)

with TaskGroup(
    group_id="Transform_Data_Procurement",
    dag=procurement_catalog_dag,
) as Transform_Data_Procurement:

    t1 = CustomPostgresOperator(
        task_id="Process_data_procurement",
        sql_file_path="scripts/products/procurement_catalog_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={"pc_name": PC_NAME},
        autocommit=True,
        dag=procurement_catalog_dag,
    )

    t2 = PythonOperator(
        task_id="Check_data_procurement",
        python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=procurement_catalog_dag,
    )

    t1 >> t2 

Load_Data_Procurement = PythonOperator(
    task_id="Load_Data_Procurement",
    python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "action": "{{ params.action }}",
        "table_temp": f"raw.{PC_NAME}_org_procurement_release",
        "schema_release": "release_product",
        "table_release": "org_procurement",
        "loader_type_name": "org-procurement",
    },
    dag=procurement_catalog_dag,
)

Extract_Data_Custom_Field = ExcelToPostgresOperator(
    task_id="Extract_Data_CF_Procurement",
    excel_path=EXCEL_PATH,
    sheet_name="custom_field",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="custom_field",
    schema="raw",
    dag=procurement_catalog_dag,
)

Transform_Data_Custom_Field = CustomPostgresOperator(
    task_id="Process_data_custom_field",
    sql_file_path="scripts/products/custom_field.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    dag=procurement_catalog_dag,
)

# Tạo các dummy operators cho cả hai paths
custom_field_start = DummyOperator(
    task_id='custom_field_path_start',
    dag=procurement_catalog_dag
)

normal_path_start = DummyOperator(
    task_id='normal_path_start',
    dag=procurement_catalog_dag
)

# Tạo join point trước Transform_Data_Procurement
join_before_transform = DummyOperator(
    task_id='join_before_transform',
    trigger_rule='none_failed',
    dag=procurement_catalog_dag
)


def branch_func(**context):
    if context['params']['custom_field']:
        return "custom_field_path_start"
    return "normal_path_start"

# Branch operator
branch_task = BranchPythonOperator(
    task_id='branch_task',
    python_callable=branch_func,
    provide_context=True,
    dag=procurement_catalog_dag
)

# Định nghĩa các task dependencies

# 1. Branch task điều hướng đến các paths
branch_task >> [custom_field_start, normal_path_start]

# 2. Path với custom field
Extract_Data_Procurement >> custom_field_start
Extract_Data_Custom_Field >> custom_field_start
custom_field_start >> Transform_Data_Custom_Field
Transform_Data_Custom_Field >> join_before_transform

# 3. Path không có custom field
Extract_Data_Procurement >> normal_path_start
normal_path_start >> join_before_transform

# 4. Common path sau join
join_before_transform >> Transform_Data_Procurement
Transform_Data_Procurement >> Load_Data_Procurement
Load_Data_Procurement