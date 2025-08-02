import logging
from datetime import datetime
import time
from airflow.operators.python import PythonOperator
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from common.release_utils import BlueskyOperations, HotseaOperations
from common.base_dag import BaseDAG
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator
from dags.common.process_utils import Processor


POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Organization/Template_HotFix_202501.xlsx"
PC_NAME = "chientn"


class NewOrgProcessor(Processor):
    def check_data_input(self, **kwargs):
        checks = [
            # Check duplicate friendly!
            {
                "query": f"""
                    select distinct friendly_url_id from raw."Template_Hotfix" group by friendly_url_id having count (friendly_url_id) > 1;
                """,
                "message": "duplicate friendly!",
                "log_format": "friendly_url_id: {0}"
            },
            # Check duplicate org_id
            {
                "query": f"""
                    SELECT DISTINCT tax_code FROM raw."Template_Hotfix" GROUP BY tax_code HAVING COUNT (tax_code) > 1;
                """,
                "message": "duplicate tax_code!",
                "log_format": "tax_code: {0}"
            },
            # Check duplicate hs_id
            {
                "query": f"""
                    SELECT DISTINCT uuid FROM raw."Template_Hotfix" GROUP BY uuid HAVING COUNT (uuid) > 1;
                """,
                "message": "duplicate uuid!",
                "log_format": "uuid: {0}"
            },
        ]
        self.check_and_log(checks)

    def export_data(self, **kwargs):
        month_crawled = self.get_previous_month()

        query = f"""
        SELECT raw.hotfix_org_dc_format('uuid in (select uuid from raw."Template_Hotfix")');

        SELECT a.*,
               b.value AS "company_size",
               c.value AS "annual_revenue"
        FROM raw.{PC_NAME}_hotfix_org_temp a
        LEFT JOIN organization_size b ON a.total_number_emp_id = b.id
        LEFT JOIN organization_total_annual_revenue c ON a.total_annual_revenue_id = c.id;
        """
        path = "organization/export_data/final_data"
        filename = f"org_{month_crawled}.xlsx"
        sheet_name = "org"

        self.export_data_to_excel(query, sheet_name, path, filename)

    def give_data_into_queue_org(self, table_temp, env, action):
        queries = [
            f"SELECT raw.release_envir('{table_temp}', '{env}', '{action}');",
            f"SELECT raw.org_infor_release_final('bluesky_release', 'organization');"
        ]
        for query in queries:
            result = self.execute_query(query, fetch=True)
            if result and query == queries[-1]:
                return result
        return None

    def release(self, **kwargs):
        logging.info("Releasing database connections")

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
            result = self.give_data_into_queue_org(table_temp, env, "update",)
            logging.info(f"Created temporary table data for {env}")
            print(result[0][0])

            if result[0][0] == 'Done - org_infor_release_final':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(POSTGRES_HS_CONN_ID)
                connect_bs = BlueskyOperations(POSTGRES_BS_CONN_ID)
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                start_time = time.time()
                timeout = 900
                while True:
                    elapsed_time = time.time() - start_time
                    if elapsed_time >= timeout:
                        connect_bs.update_bs_id_null(utc_timezone, schema_release, table_release)
                        connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
                        break
                    try:
                        connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
                        break
                    except:
                        time.sleep(5)
            else:
                raise Exception("Failed to release data", result)

upload_neworg_dag = BaseDAG(
    dag_id="upload_neworg",
    tags=["Organizations"],
    description="Doanh nghiệp mới thành lập",
    params={
        "envs": Param(
            ["qc", "uat"],
            type="array",
            title="Choose environment to release",
            description="Choose environments to release",
            examples=["qc", "uat", "dev", "demo", "prod"],
        ),
    },
).get_dag()

Extract_Data_NewOrg = ExcelToPostgresOperator(
    task_id="Extract_Data_NewOrg",
    excel_path=EXCEL_PATH,
    sheet_name="org_new",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="Template_Hotfix",
    schema="raw",
    dag=upload_neworg_dag,
)

with TaskGroup(
    group_id="Transform_Data_NewOrg",
    dag=upload_neworg_dag,
) as Transform_Data_NewOrg:
    
    t1 = CustomPostgresOperator(
        task_id="Process_neworg",
        sql_file_path="scripts/organization/hotfix_org_process.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        autocommit=True,
        dag=upload_neworg_dag,
    )

    t2 = PythonOperator(
        task_id="Check_data_orgnew",
        python_callable=NewOrgProcessor(POSTGRES_HS_CONN_ID).check_data_input,
        provide_context=True,
        dag=upload_neworg_dag,
    )

    t3 = CustomPostgresOperator(
        task_id="Insert_data_neworg",
        sql_file_path="scripts/organization/hotfix_org_into_data.sql",
        postgres_conn_id=POSTGRES_HS_CONN_ID,
        params={"table": "Template_Hotfix"},
        autocommit=True,
        dag=upload_neworg_dag,
    )

    t1 >> t2 >> t3

Export_Data_NewOrg = PythonOperator(
    task_id="Export_Data_NewOrg",
    python_callable=NewOrgProcessor(POSTGRES_HS_CONN_ID).export_data,
    provide_context=True,
    dag=upload_neworg_dag,
)

Load_Data_NewOrg = PythonOperator(
    task_id="Load_Data_NewOrg",
    python_callable=NewOrgProcessor(POSTGRES_HS_CONN_ID).release,
    op_kwargs={
        "envs": "{{ params.envs }}",
        "table_temp": f"raw.org_release_temp",
        "schema_release": "hot_fix",
        "table_release": "organization",
        "loader_type_name": "organization",
    },
    dag=upload_neworg_dag,
)

Extract_Data_NewOrg >> Transform_Data_NewOrg >> [Load_Data_NewOrg,Export_Data_NewOrg]