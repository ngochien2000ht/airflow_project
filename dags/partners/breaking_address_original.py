from airflow.operators.python import PythonOperator
from common.base_dag import BaseDAG
from common.process_utils import Processor
from plugins.operators import ExcelToPostgresOperator, CustomPostgresOperator

POSTGRES_HS_CONN_ID = "pg_standardized"
POSTGRES_BS_CONN_ID = "pg_bluesky_release"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Relationship_Orgs/orgs_customer.xlsx"
PC_NAME = "chientn"

class CleanOrgPartner(Processor):
    def export_data(self):
        query = f"""
            select * from raw."orgs_customer_breaking_address" order by tax_code;
        """
        path= "partner/export_data"
        filename = f"org_clean.xlsx"
        sheet_name = "org"

        self.export_data_to_excel(query, sheet_name, path, filename)

clean_org_partner_dag = BaseDAG(
    dag_id="clean_org_partner",
    tags=["Partners"],
    description="Xử lý dữ liệu Org",
    params=None,
    # params={
    #     "taxcode": Param(
    #         type="",
    #         title="Tax Code of Organization",
    #         description="Fill Tax Code",
    #     ),
    # },
).get_dag()

Extract_Clean_Org_Partner = ExcelToPostgresOperator(
    task_id="Extract_Clean_Org_Partner",
    excel_path=EXCEL_PATH,
    sheet_name="org",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    table_name="orgs_customer_breaking_address",
    schema="raw",
    dag=clean_org_partner_dag,
)

Transform_Clean_Org_Partner = CustomPostgresOperator(
    task_id="Transform_Clean_Org_Partner",
    sql_file_path="scripts/partners/breaking_address_original.sql",
    postgres_conn_id=POSTGRES_HS_CONN_ID,
    autocommit=True,
    dag=clean_org_partner_dag,
)

Export_Cleaned_Org_Partner = PythonOperator(
    task_id="Export_Cleaned_Org_Partner",
    python_callable=CleanOrgPartner(POSTGRES_HS_CONN_ID).export_data,
    provide_context=True,
    dag=clean_org_partner_dag,
)

Extract_Clean_Org_Partner >> Transform_Clean_Org_Partner >> Export_Cleaned_Org_Partner