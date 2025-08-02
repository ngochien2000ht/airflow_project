import logging
from datetime import datetime
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator
from dags.common.process_utils import Processor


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
                    SELECT    DISTINCT variant_uuid
                    FROM      raw.org_product
                    GROUP BY  variant_uuid
                    HAVING    COUNT(variant_uuid) > 1;
                """,
                "message": "product variants",
                "log_format": "variant_uuid: {0}"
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
            result = self.give_data_into_queue(table_temp,schema_release, table_release, env, action,)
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

product_catalog_dag = BaseDAG(
    dag_id="product_catalog",
    tags=["Products"],
    description="Sản Phẩm Bán",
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

Extract_Data_Product = ExcelToPostgresOperator(
    task_id="Extract_Data_Product",
    excel_path=EXCEL_PATH,
    sheet_name="org_product",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="org_product",
    schema="raw",
    dag=product_catalog_dag,
)

with TaskGroup(
    group_id="Transform_Data_Products",
    dag=product_catalog_dag,
) as Transform_Data_Product:
    
    t1 = CustomPostgresOperator(
        task_id="Process_data_product",
        sql_file_path="scripts/products/product_catalog_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={"pc_name": PC_NAME},
        autocommit=True,
        dag=product_catalog_dag,
    )

    t2 = PythonOperator(
        task_id="Check_data_procurement",
        python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=product_catalog_dag,
    )

    t1 >> t2 

Load_Data_Product = PythonOperator(
    task_id="Load_Data_Product",
    python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "action": "{{ params.action }}",
        "table_temp": f"raw.{PC_NAME}_product_org_data_temp",
        "schema_release": "release_product",
        "table_release": "org_product",
        "loader_type_name": "org-product",
    },
    dag=product_catalog_dag,
)

Extract_Data_Custom_Field = ExcelToPostgresOperator(
    task_id="Extract_Data_CF_Procurement",
    excel_path=EXCEL_PATH,
    sheet_name="custom_field",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="custom_field",
    schema="raw",
    dag=product_catalog_dag,
)

Transform_Data_Custom_Field = CustomPostgresOperator(
    task_id="Process_data_custom_field",
    sql_file_path="scripts/products/custom_field.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    dag=product_catalog_dag,
)

# Tạo các dummy operators cho cả hai paths
custom_field_start = DummyOperator(
    task_id='custom_field_path_start',
    dag=product_catalog_dag
)

normal_path_start = DummyOperator(
    task_id='normal_path_start',
    dag=product_catalog_dag
)

# Tạo join point trước Transform_Data_Procurement
join_before_transform = DummyOperator(
    task_id='join_before_transform',
    trigger_rule='none_failed',
    dag=product_catalog_dag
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
    dag=product_catalog_dag
)

# Định nghĩa các task dependencies

# 1. Branch task điều hướng đến các paths
branch_task >> [custom_field_start, normal_path_start]

# 2. Path với custom field
Extract_Data_Product >> custom_field_start
Extract_Data_Custom_Field >> custom_field_start
custom_field_start >> Transform_Data_Custom_Field
Transform_Data_Custom_Field >> join_before_transform

# 3. Path không có custom field
Extract_Data_Product >> normal_path_start
normal_path_start >> join_before_transform

# 4. Common path sau join
join_before_transform >> Transform_Data_Product
# Transform_Data_Product >> Load_Data_Product
