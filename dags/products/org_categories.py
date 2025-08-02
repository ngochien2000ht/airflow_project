import logging
from datetime import datetime
from typing import List, Optional
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from common.release_utils import BlueskyOperations,HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import ExcelToPostgresOperator,CustomPostgresOperator


POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Product/Org_Procurement_Categories.xlsx"
PC_NAME = "chientn"
EXCEL_NAME = 'Org_Procurement_Categories.xlsx'
FOLDER_NAME = 'product'


class CategoryProcessor:
    def __init__(self, conn_id: str):
        self.conn_id = conn_id
        self.hook = PostgresHook(postgres_conn_id=conn_id)

    def execute_query(self, query: str, fetch: bool = False) -> Optional[List]:
        with self.hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                if fetch:
                    return cursor.fetchall()
                conn.commit()
        return None

    def give_data_into_queue_categories(self, table_temp, table, env, action):
        query1 = f"""
            SELECT raw.release_envir('{table_temp}', '{env}', '{action}');
        """
        self.execute_query(query1)

        query2 = f"""
            SELECT raw.data_release('{table_temp}', 'bluesky_release', 'release_product', '{table}');
        """
        return self.execute_query(query2, fetch=True)

def process_product_categories(**context):
    query1 = """
        SELECT * FROM org_categories 
        WHERE name || org_name || parent_name IN (
            SELECT org_cat || org_name || "org_cat_parent" 
            FROM raw."Org_Categories" 
            WHERE action <> 'update'
        );
    """
    query2 = """
            -- Update action to 'insert' for records with empty action and not in org_categories
            UPDATE raw."Org_Categories"
            SET action = 'insert'
            WHERE action = ''
            AND org_cat_uuid NOT IN (
                SELECT uuid 
                FROM org_categories
            );

            -- Insert new records into org_categories from Org_Categories where action = 'insert'
            INSERT INTO org_categories (
                uuid, name, parent_uuid, cat_level, org_id, tax_code, org_name, sorting, parent_name, "desc",  "version",
                maximum_deviation_rate, income_account, expense_account, returns_account, stock_valuation_account, 
                production_account
            )
            SELECT 
                org_cat_uuid,org_cat,parent_uuid,level,org_uuid,org_tax_code,org_name,sorting,org_cat_parent,"desc_vn", "version",
                CASE 
                    WHEN maximum_deviation_rate = '' THEN NULL 
                    ELSE maximum_deviation_rate::int 
                END AS maximum_deviation_rate,
                CASE 
                    WHEN income_account_code <> '' THEN 
                        json_build_object(
                            'id', income_account_id::int, 
                            'code', income_account_code, 
                            'name', income_account_name, 
                            'type', income_account_type
                        ) 
                    ELSE 
                        NULL 
                END AS income_account,
                CASE 
                    WHEN expense_account_code <> '' THEN 
                        json_build_object(
                            'id', expense_account_id::int, 
                            'code', expense_account_code, 
                            'name', expense_account_name, 
                            'type', expense_account_type
                        ) 
                    ELSE 
                        NULL 
                END AS expense_account,
                CASE 
                    WHEN returns_account_code <> '' THEN 
                        json_build_object(
                            'id', returns_account_id::int, 
                            'code', returns_account_code, 
                            'name', returns_account_name, 
                            'type', returns_account_type
                        ) 
                    ELSE 
                        NULL 
                END AS returns_account,
                CASE 
                    WHEN stock_valuation_account_code <> '' THEN 
                        json_build_object(
                            'id', stock_valuation_account_id::int, 
                            'code', stock_valuation_account_code, 
                            'name', stock_valuation_account_name, 
                            'type', stock_valuation_account_type
                        ) 
                    ELSE 
                        NULL 
                END AS stock_valuation_account,
                CASE 
                    WHEN production_account_code <> '' THEN 
                        json_build_object(
                            'id', production_account_id::int, 
                            'code', production_account_code, 
                            'name', production_account_name, 
                            'type', production_account_type
                        ) 
                    ELSE 
                        NULL 
                END AS production_account
            FROM 
                raw."Org_Categories" 
            WHERE 
                action = 'insert';
        """
    processor = CategoryProcessor(POSTGRES_HS_CONN_ID)
    existing_records = processor.execute_query(query1, fetch=True)
    
    if existing_records:
        for record in existing_records:
            logging.info(f"Existing record found: {record}")
    else:
        processor.execute_query(query2)
        logging.info("Product categories inserted successfully")

def prepare_product_categories_record(**context):
    query1="""
        SELECT org_cat FROM raw."Org_Categories" 
        WHERE action <> '';
    """
    query2="""
        select raw.release_org_categories(
            '"Org_Categories"'
            ,'uuid in (select org_cat_uuid from raw."Org_Categories" where action <> '''')'
        );
    """
    query3=f"""
        select * from (
        select value ->> 'order' as "order", * from raw.{PC_NAME}_org_categories_temp
        )a order by  "order"::int;
    """
    processor = CategoryProcessor(POSTGRES_HS_CONN_ID)
    org_cat_uuid = processor.execute_query(query1, fetch=True)

    if org_cat_uuid:
        processor.execute_query(query2)
        logging.info("Run org_cat_uuid successfully")
        records = processor.execute_query(query3, fetch=True)
        for record in records:
            logging.info(record[2])
    else:
        raise Exception("Check data input product categories")

def release_db(**kwargs):
    logging.info("Releasing database connections")
    table_temp = kwargs.get('table_temp')
    action = kwargs.get('action')
    schema_release = kwargs.get('schema_release')
    table_release = kwargs.get('table_release')
    loader_type_name = kwargs.get('loader_type_name')
    utc_timezone = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')

    for env in kwargs['params']['envs']:
        processor = CategoryProcessor(POSTGRES_HS_CONN_ID)
        result = processor.give_data_into_queue_categories(table_temp, table_release, env, action)

        if result[0][0] == 'Done - data_release':
            logging.info(f"Release completed at {utc_timezone} on {env}")
            connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
            connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
            connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)
            connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
        else:
            raise Exception("Failed to release data",result)

def process_procurement_categories(**context):
    query1 = """
        SELECT * 
        FROM org_procurement_category 
        WHERE name || org_name || parent_name IN (
            SELECT org_cat || org_name || org_cat_parent 
            FROM raw."Procurement_Categories" 
            WHERE action <> 'update'
        );    
    """
    query2 = """
            -- Update action to 'insert' for records with empty action and not in org_procurement_category
            UPDATE raw."Procurement_Categories" a
            SET action = 'insert'
            WHERE a.action = ''
            AND a.proc_cat_uuid NOT IN (
                SELECT uuid
                FROM org_procurement_category
            );

            -- Insert new records into org_procurement_category
            INSERT INTO org_procurement_category (
                uuid, name, parent_uuid, cat_level, org_id, tax_code, org_name, sorting, parent_name, name_en, "desc", "version",
                income_account, expense_account, returns_account, stock_valuation_account, production_account
            )
            SELECT 
                proc_cat_uuid, org_cat, parent_uuid, level, org_uuid, org_tax_code, org_name, sorting, org_cat_parent, org_cat, "desc_vn", "version",
                CASE 
                    WHEN income_account_code <> '' THEN 
                        json_build_object('id', income_account_id::int, 'code', income_account_code, 'name', income_account_name, 'type', income_account_type) 
                    ELSE 
                        NULL 
                END AS income_account,
                CASE 
                    WHEN expense_account_code <> '' THEN 
                        json_build_object('id', expense_account_id::int, 'code', expense_account_code, 'name', expense_account_name, 'type', expense_account_type) 
                    ELSE 
                        NULL 
                END AS expense_account,
                CASE 
                    WHEN returns_account_code <> '' THEN 
                        json_build_object('id', returns_account_id::int, 'code', returns_account_code, 'name', returns_account_name, 'type', returns_account_type) 
                    ELSE 
                        NULL 
                END AS returns_account,
                CASE 
                    WHEN stock_valuation_account_code <> '' THEN 
                        json_build_object('id', stock_valuation_account_id::int, 'code', stock_valuation_account_code, 'name', stock_valuation_account_name, 'type', stock_valuation_account_type) 
                    ELSE 
                        NULL 
                END AS stock_valuation_account,
                CASE 
                    WHEN production_account_code <> '' THEN 
                        json_build_object('id', production_account_id::int, 'code', production_account_code, 'name', production_account_name, 'type', production_account_type) 
                    ELSE 
                        NULL 
                END AS production_account
            FROM 
                raw."Procurement_Categories"
            WHERE 
                action = 'insert';
        """
    processor = CategoryProcessor(POSTGRES_HS_CONN_ID)
    existing_records = processor.execute_query(query1, fetch=True)
    
    if existing_records:
        for record in existing_records:
            logging.info(f"Existing record found: {record}")
    else:
        processor.execute_query(query2)
        logging.info("Procuroment categories inserted successfully")

def prepare_procurement_categories_record(**context):
    query1="""
        SELECT proc_cat_uuid
        FROM raw."Procurement_Categories"
        WHERE action <> '';
    """
    query2="""
        SELECT raw.release_org_procurement_categories(
            '"Procurement_Categories"',
            'uuid IN (
                SELECT proc_cat_uuid 
                FROM raw."Procurement_Categories" 
                WHERE action <> ''''
            )'
        );
    """
    query3=f"""
        SELECT *
        FROM (
            SELECT 
                value ->> 'order' AS "order", 
                * 
            FROM raw.{PC_NAME}_org_procurement_categories_temp
        ) a
        ORDER BY "order"::int;
    """
    processor = CategoryProcessor(POSTGRES_HS_CONN_ID)
    org_cat_uuid = processor.execute_query(query1, fetch=True)

    if org_cat_uuid:
        processor.execute_query(query2)
        logging.info("Run org_cat_uuid successfully")
        records = processor.execute_query(query3, fetch=True)
        for record in records:
            logging.info(record[2])
    else:
        raise Exception("Check data input for procuroment categories")
    
additional_args={
    'expected_filename': EXCEL_NAME,
    'folder_template': FOLDER_NAME,
}

#Nhóm sản phẩm bán
org_categories_product_dag = BaseDAG(
    dag_id="org_categories_product",
    description="Nhóm sản phẩm bán",
    tags=['Products'],
    additional_default_args=additional_args,
    params={
        'envs': Param(
            ["qc", "uat"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
        'action': Param(
            type="string",
            title="Action",
            description="Choose action to process",
            enum=["update", "insert"],
        ),
    }
).get_dag()

Extract_Data_Org_Product = ExcelToPostgresOperator(
    task_id="Extract_Data_Org_Product",
    excel_path=EXCEL_PATH,
    sheet_name="org_cat",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name='Org_Categories',
    schema='raw',
    dag=org_categories_product_dag,
)

with TaskGroup(
    group_id="Transform_Data_Product_PP",
    dag=org_categories_product_dag,
) as Transform_Data_Org_Product:

    t1 = CustomPostgresOperator(
        task_id="update_db_product_categories",
        sql_file_path="scripts/products/org_product_categories.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=org_categories_product_dag,
        )

    t2 = PythonOperator(
        task_id="process_product_categories",
        python_callable=process_product_categories,
        dag=org_categories_product_dag,
        )

    t3 = PythonOperator(
        task_id="prepare_product_categories_record",
        python_callable=prepare_product_categories_record,
        dag=org_categories_product_dag,
        )

    t1 >> t2 >> t3

Load_Data_Org_Product = PythonOperator(
    task_id="Load_Data_Org_Product",
    python_callable=release_db,
    op_kwargs={
        'envs': "{{ params.envs }}",
        'action': "{{ params.action }}",
        'table_temp': f'raw.{PC_NAME}_org_categories_temp',  
        'schema_release': 'release_product',
        'table_release': 'org_categories',   
        'loader_type_name': 'org-category',

    },
    dag=org_categories_product_dag,
)



#Nhóm sản phẩm mua
org_categories_procurement_dag = BaseDAG(
    dag_id="org_categories_procurement",
    description="Nhóm sản phẩm mua",
    tags=['Products'],
    additional_default_args=additional_args,
    params={
        'envs': Param(
            ["qc", "uat"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
        'action': Param(
            type="string",
            title="Action",
            description="Choose action to process",
            enum=["update", "insert"],
        ),
    }
).get_dag()

Extract_Data_Org_Procurement = ExcelToPostgresOperator(
    task_id="Extract_Data_Org_Procurement",
    excel_path=EXCEL_PATH,
    sheet_name="proc_cat",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name='Procurement_Categories',
    schema='raw',
    dag=org_categories_procurement_dag,
)

with TaskGroup(
    group_id="Transform_Data_Product_PP",
    dag=org_categories_procurement_dag,
) as Transform_Data_Org_Procurement:
    
    t4 = CustomPostgresOperator(
        task_id="update_db_procurement_categories",
        sql_file_path="scripts/products/org_procurement_categories.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=org_categories_procurement_dag,
    )

    t5 = PythonOperator(
        task_id="process_procurement_categories",
        python_callable=process_procurement_categories,
        dag=org_categories_procurement_dag,
    )

    t6 = PythonOperator(
        task_id="prepare_procurement_categories_record",
        python_callable=prepare_procurement_categories_record,
        dag=org_categories_procurement_dag,
    )   

    t4 >> t5 >> t6

Load_Data_Org_Procurement = PythonOperator(
    task_id="Load_Data_Org_Procurement",
    python_callable=release_db,
    op_kwargs={
        'envs': "{{ params.envs }}",
        'action': "{{ params.action }}",
        'table_temp': f'raw.{PC_NAME}_org_procurement_categories_temp',  
        'schema_release': 'release_product',
        'table_release': 'org_procurement_category',   
        'loader_type_name': 'org-procurement-category',
    },
    dag=org_categories_procurement_dag,
)

Extract_Data_Org_Product >> Transform_Data_Org_Product >> Load_Data_Org_Product
Extract_Data_Org_Procurement >> Transform_Data_Org_Procurement >> Load_Data_Org_Procurement