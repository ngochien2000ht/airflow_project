import logging
import pandas as pd
from sqlalchemy import create_engine
from airflow.providers.postgres.hooks.postgres import PostgresHook
from dags.common.release_utils import HotseaOperations

POSTGRES_HS_CONN_ID = "pg_standardized"
EXCEL_PATH = "/mnt/d/Atalink_Release/Release_Organization/crawl/dissolutions.xlsx"

def import_data_to_raw(excel_path, sheet_name, table_name, schema):
    log = logging.getLogger(__name__)
    hook = PostgresHook(postgres_conn_id=POSTGRES_HS_CONN_ID)

    try:
        with hook.get_conn() as conn:
            engine = create_engine(hook.get_uri())

            log.info(f"Reading Excel file: {excel_path}, Sheet: {sheet_name}")
            df = pd.read_excel(excel_path, sheet_name=sheet_name, dtype=str)
            df = df.applymap(lambda x: str(x).strip().replace('\n', '') if pd.notna(x) else '')

            df.to_sql(name=table_name, con=engine, schema=schema, if_exists='replace', index=False)
            log.info(f"Successfully imported {len(df)} rows to {schema}.{table_name}")

    except Exception as e:
        log.error(f"Error importing data: {str(e)}")
        raise

    finally:
        if 'engine' in locals():
            engine.dispose()

def import_data_to_data_crawl():
    log = logging.getLogger(__name__)
    ops = HotseaOperations(POSTGRES_HS_CONN_ID)

    queries = [
        """
        DELETE FROM raw.org_crawl_new 
        WHERE tax_code IN (SELECT tax_code FROM data_crawl.org_new);
        """,
        """
        INSERT INTO data_crawl.org_new (
            "web-scraper-order", "web-scraper-start-url", tax_code, industry, name, 
            trading_name, active_day, status, address, own_direct, phone, 
            type_business, main_vsic_name, main_vsic_code, email, month
        )
        SELECT 
            "web-scraper-order", "web-scraper-start-url", tax_code, industry, name, 
            trading_name, active_day, status, address, own_direct, phone, 
            type_business, main_vsic_name, main_vsic_code, email, month
        FROM raw.org_crawl_new;
        """
    ]
    try:
        for query in queries:
            ops.execute_query(query)
        log.info("Successfully imported data to data_crawl.org_new")
    except Exception as e:
        log.error(f"Error importing data: {str(e)}")
        raise

def import_org_dissolution_to_data_crawl():
    log = logging.getLogger(__name__)
    ops = HotseaOperations(POSTGRES_HS_CONN_ID)

    query = """
        INSERT INTO data_crawl.org_dissolution (
            org_name, tax_code, time_created, address, 
            status, month
        )
        SELECT 
            org_name, tax_code, time_created, address, 
            status, month
        FROM raw.org_crawl_dissolution;
    """
    try:
        ops.execute_query(query)
        log.info("Successfully imported data to data_crawl.org_dissolution")
    except Exception as e:
        log.error(f"Error importing data: {str(e)}")
        raise

def main():
    # import_data_to_raw(EXCEL_PATH, "org", "org_crawl_new", "raw")
    import_data_to_raw(EXCEL_PATH, "Sheet1", "org_crawl_dissolution", "raw")
    import_org_dissolution_to_data_crawl()

if __name__ == "__main__":
    main()