import logging
from datetime import datetime
from typing import List, Optional
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from common.process_utils import Processor
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Product/Product_Merged.xlsx"
PC_NAME = "chientn"
EXCEL_NAME='Product_Merged.xlsx'
FOLDER_NAME = 'product'

class ProductProcessor(Processor):
    def check_data_input(self, **context):
        checks = [
            # Check normalized product name
            {
                "query": """
                    SELECT a.normalized_prod_name
                    FROM raw."product_merged" a
                    LEFT JOIN master_products b ON a.normalized_prod_name = b.normalized_prod_name
                    WHERE a.prod_uom_master <> b.prod_uom_master;
                """,
                "message": "normalized product name",
                "log_format": "normalized_prod_name: {0}"
            },
            # Check hs_id or normalized_prod_name
            {
                "query": f"""
                    SELECT b.normalized_prod_name, a.hs_id 
                    FROM master_products a 
                    RIGHT JOIN raw."product_merged" b ON a.hs_id = b.hs_id 
                    WHERE a.normalized_prod_name <> b.normalized_prod_name;
                """,
                "message": "hs_id or normalized_prod_name",
                "log_format": "hs_id: {1}, normalized_prod_name: {0}"
            },
            # Check hs_id or normalized_prod_name (Master UUID)
            {
                "query": f"""
                    SELECT hs_id, normalized_prod_name 
                    FROM raw."product_merged" 
                    WHERE prod_org_uuid = '' OR variant_uuid = '' OR prod_master_uuid = '';
                """,
                "message": "hs_id or normalized_prod_name (Master UUID)",
                "log_format": "hs_id: {0}, normalized_prod_name: {1}"
            },
            # Check madein/origin
            {
                "query": f"""
                    SELECT madein, origin
                    FROM raw."product_merged"
                    WHERE (madein <> 'Contact Us' AND madein NOT IN (SELECT DISTINCT country_name FROM "mgmt_country_code"))
                    OR (origin <> 'Contact Us' AND origin NOT IN (SELECT country_name FROM "mgmt_country_code"));
                """,
                "message": "Madein/Origin",
                "log_format": "Madein: {0}, Origin: {1}"
            },
            # Check product price
            {
                "query": f"""
                    SELECT DISTINCT prod_price, prod_price_master 
                    FROM raw."product_merged"
                    WHERE (parent_item_key = '' OR parent_item_key <> normalized_prod_name)
                    AND ((prod_price NOT ILIKE '%;%' AND REPLACE(sf_price,',','')::bigint < REPLACE(prod_price,',','')::bigint)
                    OR (prod_price_master NOT ILIKE '%;%' AND REPLACE(sf_price,',','')::bigint < REPLACE(prod_price_master,',','')::bigint));
                """,
                "message": "product price",
                "log_format": "prod_price: {0}, prod_price_master: {1}"
            },
            # Check product variant
            {
                "query": f"""
                    SELECT DISTINCT prod_uom_master, prod_uom 
                    FROM raw."product_merged" 
                    WHERE raw.count_string_in_string(prod_uom_master,';') <> raw.count_string_in_string(prod_uom_master_uuid,';') 
                    OR raw.count_string_in_string(prod_uom,';') <> raw.count_string_in_string(prod_uom_uuid,';')
                    OR prod_uom_master_uuid = '' OR prod_uom_uuid = '';
                """,
                "message": "UOM",
                "log_format": "prod_uom_master: {0}, prod_uom: {1}"
            },
            # Check atalink_sku
            {
                "query": f"""
                    SELECT atalink_sku 
                    FROM raw.{PC_NAME}_atalink_sku_temp 
                    GROUP BY atalink_sku 
                    HAVING COUNT(atalink_sku) > 1;
                """,
                "message": "Atalink SKU",
                "log_format": "atalink_sku: {0}"
            },
            # Check for empty action
            {
                "query": f"""
                    SELECT hs_id
                    FROM raw."product_merged"
                    WHERE action IS NULL OR action = '';
                """,
                "message": "Products with empty action",
                "log_format": "hs_id: {0}"
            },
        ]

        self.check_and_log(checks)

    def release_free_master_product(self, **kwargs):
        logging.info("Releasing database connections")
        table_temp = kwargs.get('table_temp')
        action = kwargs.get('action')
        schema_release = kwargs.get('schema_release')
        table_release = kwargs.get('table_release')
        loader_type_name = kwargs.get('loader_type_name')
        release_img = kwargs["params"]["release_img"]
        utc_timezone = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        # query_create_tbl_data = """
        #     SELECT    raw.release_product_create_tbl_data (
        #         'inactive_reason not ilike ''%delete%'' and prod_org_uuid in (select prod_org_uuid from raw."product_merged")',
        #         '' -- action 
        #         );
        # """
        count_check_data = f"""
            SELECT    COUNT(*)
            FROM      raw.{PC_NAME}_free_master_product_variant;        
        """
        # self.execute_query(query_create_tbl_data)
        count_check_data = self.execute_query(count_check_data, fetch=True)[0][0]
        logging.info(f"Amount of data: {count_check_data}")

        for env in kwargs["params"]["envs"]:
            result = self.give_data_into_queue(table_temp, schema_release, table_release, env, action)
            logging.info(f"Created temporary table data for {env}")
            
            if result is not None and result[0][0] == 'Done - data_release':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)

                if release_img:
                    from colorama import Fore, Back, Style
                    result_img = self.give_data_into_queue(f'raw.{PC_NAME}_product_img_temp', schema_release, 'product_img', env, action)
                    logging.info(f"Release images {Fore.BLACK}{result_img}")
                    if result_img[0][0] == 'Done - data_release':
                        connect_hs.handle_data_loading(env, 'media-photo', schema_release, 'product_img')
                        connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, 'product_img')
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)

            else:
                raise Exception("Failed to release Free master products ",result)

    def release_master_product(self, **kwargs):
        logging.info("Releasing database connections")
        action = kwargs.get('action')
        schema_release = kwargs.get('schema_release')
        release_img = kwargs["params"]["release_img"]
        utc_timezone = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

        query_create_tbl_data = """
            SELECT    raw.release_product_create_tbl_data (
                'inactive_reason not ilike ''%delete%'' and prod_org_uuid in (select prod_org_uuid from raw."product_merged")',
                '' -- action 
                );
        """
        count_check_data = f"""
            SELECT    COUNT(*)
            FROM      raw.{PC_NAME}_free_master_product_variant;        
        """
        self.execute_query(query_create_tbl_data)
        count_check_data = self.execute_query(count_check_data, fetch=True)[0][0]
        logging.info(f"Amount of data: {count_check_data}")

        for env in kwargs["params"]["envs"]:
            result_master_product = self.give_data_into_queue(f'raw.{PC_NAME}_product_master_temp', schema_release, 'master_product', env, action)
            result_master_product_variant = self.give_data_into_queue(f'raw.{PC_NAME}_product_master_variant_temp', schema_release, 'master_product_variant', env, action)
            logging.info(f"Created temporary table data for {env}")
            
            if result_master_product[0][0] == 'Done - data_release' and result_master_product_variant[0][0] == 'Done - data_release':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)

                if release_img:
                    from colorama import Fore, Back, Style
                    result_img = self.give_data_into_queue('raw.f{PC_NAME}_product_img_temp', schema_release, 'product_img', env, action)
                    logging.info(f"Release images {Fore.BLACK}{result_img}")
                    if result_img[0][0] == 'Done - data_release':
                        connect_hs.handle_data_loading(env, 'media-photo', 'release_product', 'product_img')
                        connect_bs.wait_handle_loaded(env, utc_timezone, 'release_product', 'product_img')

                connect_hs.handle_data_loading(env, 'master-product', schema_release, 'master_product')
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, 'master_product')
                connect_hs.handle_data_loading(env,'master-product-variant', schema_release,'master_product_variant')
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release,'master_product_variant')

            else:
                raise Exception("Failed to release master products")


additional_args={
    'expected_filename': EXCEL_NAME,
    'folder_template': FOLDER_NAME,
}
    
product_master_dag = BaseDAG(
    dag_id="product_master_dag",
    tags=["Products"],
    description="Sản Phẩm Master đã verify",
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
        "release_img": Param(
            default=False,
            type="boolean",
            title="Release Image",
            description="Choose to release image or not",
        ),
    },
).get_dag()

# Extract_Data_Product = ExcelToPostgresOperator(
#     task_id="Extract_Data_Products",
#     excel_path=EXCEL_PATH,
#     sheet_name="product",
#     postgres_conn_id=POSTGRES_HS_CONN_ID,
#     table_name="product_merged",
#     schema="raw",
#     dag=product_master_dag,
# )

# with TaskGroup(
#     group_id="Transform_Data_Products",
#     dag=product_master_dag,
# ) as Transform_Data_Product:

#     t1 = CustomPostgresOperator(
#         task_id="Process_data_product",
#         sql_file_path="scripts/products/product_process.sql",
#         postgres_conn_id=POSTGRES_HS_CONN_ID,
#         params={"pc_name": PC_NAME},
#         autocommit=True,
#         dag=product_master_dag,
#     )

#     t2 = PythonOperator(
#         task_id="Check_data_product",
#         python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).check_data_input,
#         provide_context=True,
#         dag=product_master_dag,
#     )

#     t3 = CustomPostgresOperator(
#         task_id="Import_data_into_master",
#         sql_file_path="scripts/products/product_import_into_master.sql",
#         postgres_conn_id=POSTGRES_HS_CONN_ID,
#         autocommit=True,
#         dag=product_master_dag,
#     )

#     t1 >> t2 >> t3

# Load_Data_Product = PythonOperator(
#     task_id="Load_Data_Products",
#     python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).release_master_product,
#     op_kwargs={
#         "envs": "{{ params.envs }}",
#         "action": "{{ params.action }}",
#         "release_img": "{{ params.release_img }}",
#         "schema_release": "release_product",
#     },
#     dag=product_master_dag,
# )

# Extract_Data_Product >> Transform_Data_Product >> Load_Data_Product

#DAG for Free Master Product
product_master_dag_free = BaseDAG(
    dag_id="free_product_master_dag",
    tags=["Products"],
    description="Sản Phẩm Master chưa verify",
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
        "release_img": Param(
            default=False,
            type="boolean",
            title="Release Image",
            description="Choose to release image or not",
        ),
    },
).get_dag()

Extract_Data_Product_Free = ExcelToPostgresOperator(
    task_id="Extract_Data_Product_Free",
    excel_path=EXCEL_PATH,
    sheet_name="product",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="product_merged",
    schema="raw",
    dag=product_master_dag_free,
)

with TaskGroup(
    group_id="Transform_Data_Product_Free",
    dag=product_master_dag_free,
) as Transform_Data_Product_Free:

    t4 = CustomPostgresOperator(
        task_id="Process_data_product_free",
        sql_file_path="scripts/products/product_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={"pc_name": PC_NAME},
        autocommit=True,
        dag=product_master_dag_free,
    )

    t5 = PythonOperator(
        task_id="Check_data_product_free",
        python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=product_master_dag_free,
    )

    t6 = CustomPostgresOperator(
        task_id="Import_data_into_master_free",
        sql_file_path="scripts/products/product_import_into_master.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={"pc_name": PC_NAME},
        autocommit=True,
        dag=product_master_dag_free,
    )

    t4 >> t5 >> t6

Load_Data_Product_Free = PythonOperator(
    task_id="Load_Data_Product_Free",
    python_callable=ProductProcessor(POSTGRES_HS_CONN_ID).release_free_master_product,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "action": "{{ params.action }}",
        "release_img": "{{ params.release_img }}",
        "table_temp": f"raw.{PC_NAME}_free_master_product_variant",
        "schema_release": "release_product",
        "table_release": "free_master_product_variant",
        'loader_type_name': 'free-master-product-variant',
    },
    dag=product_master_dag_free,
)

Extract_Data_Product_Free >> Transform_Data_Product_Free >> Load_Data_Product_Free