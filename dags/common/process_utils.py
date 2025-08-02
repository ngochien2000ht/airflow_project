import logging
from typing import List, Optional, Dict, Any
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import pandas as pd
from common.release_utils import BlueskyOperations, HotseaOperations

class Processor:
    def __init__(self, conn_id: str):
        self.conn_id = conn_id
        self.hook = PostgresHook(postgres_conn_id=conn_id)

    def execute_query(self, query: str, fetch: bool = False, headers: bool = False) -> Optional[List]:
        """
        Execute a SQL query and optionally fetch results.
        """
        with self.hook.get_conn() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query)
                if fetch:
                    if headers:
                        columns = [desc[0] for desc in cursor.description]
                        results = cursor.fetchall()
                        return [columns] + results
                    else:
                        return cursor.fetchall()
                conn.commit()
        return None
    


    def check_and_log(self, checks: List[Dict[str, Any]]):
        """
        Perform multiple checks and log results.
        """
        for check in checks:
            results = self.execute_query(check['query'], fetch=True)
            if results:
                error_logs = [check['log_format'].format(*item) for item in results]
                for log in error_logs:
                    logging.error(log)
                raise Exception(f"Error in {check['message']}")
            logging.info(f"{check['message']} check completed successfully")

    def give_data_into_queue(self, table_temp: str, schema: str, table: str, env: str, action: str) -> Optional[List]:
        """
        Process data release into queue.
        """
        queries = [
            f"SELECT raw.release_envir('{table_temp}', '{env}', '{action}');",
            f"SELECT raw.data_release('{table_temp}', 'bluesky_release', '{schema}', '{table}');"
        ]
        for query in queries:
            result = self.execute_query(query, fetch=True)
            if result and query == queries[-1]:
                return result
        return None
    
    def release(self, **kwargs):
        """
        Release data to target environments.
        
        Args:
            **kwargs: Keyword arguments containing:
                - action: The action to perform
                - table_temp: Temporary table name
                - schema_release: Target schema
                - table_release: Target table
                - loader_type_name: Type of loader to use
                - params: Dictionary containing environments list
        """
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
            result = self.give_data_into_queue(table_temp, schema_release, table_release, env, action)
            logging.info(f"Created temporary table data for {env}")

            if result[0][0] == 'Done - data_release':
                logging.info(f"Release completed at {utc_timezone} on {env}")
                connect_hs = HotseaOperations(self.conn_id)
                connect_hs.handle_data_loading(env, loader_type_name, schema_release, table_release)
                connect_bs = BlueskyOperations(self.conn_id)
                connect_bs.wait_handle_loaded(env, utc_timezone, schema_release, table_release)
            else:
                raise Exception("Failed to release data", result)

    def export_excel_datacrawl(self, query, filename, foldername):
        current_month = (datetime.now() - timedelta(days=1)).strftime('%Y%m')
        path_folder = os.path.join(f'/opt/airflow/templates/export/organization/{foldername}', current_month)
        path_file = os.path.join(path_folder, filename)

        if not os.path.exists(path_folder):
            os.makedirs(path_folder)

        logging.info(f"Export data to Excel")
        data = self.execute_query(query, fetch=True, headers=True)
        new_df = pd.DataFrame(data[1:], columns=data[0])
        if os.path.exists(path_file):
            existing_df = pd.read_excel(path_file)

            existing_tax_codes = set(existing_df['tax_code'].astype(str))
            new_df = new_df[~new_df['tax_code'].astype(str).isin(existing_tax_codes)]

            if not new_df.empty:
                with pd.ExcelWriter(path_file, engine='openpyxl', mode='a', if_sheet_exists='overlay') as writer:
                    new_df.to_excel(writer, sheet_name='Sheet1', header=False, index=False, startrow=writer.sheets['Sheet1'].max_row)
                logging.info(f"Appended {len(new_df)} new records to existing file: {path_file}")
            else:
                logging.info(f"No new records to append to: {path_file}")
        else:
            new_df.to_excel(path_file, sheet_name='Sheet1', index=False, engine='openpyxl')
            logging.info(f"Created new file with {len(new_df)} records: {path_file}")

    def export_data_to_excel(self, query, sheet_name, path, filename):
        path_folder = os.path.join('/opt/airflow/templates', path)
        path_file = os.path.join(path_folder, filename)

        if not os.path.exists(path_folder):
            os.makedirs(path_folder)

        logging.info(f"Export data to Excel")
        data = self.execute_query(query, fetch=True, headers=True)
        df = pd.DataFrame(data[1:], columns=data[0]) 
        df.to_excel(path_file, sheet_name=sheet_name, index=False)

    @staticmethod
    def get_previous_month() -> str:
        """
        Get the previous month in the format 'YYYYMM'.
        """
        return (datetime.now().replace(day=1) - relativedelta(days=1)).strftime('%Y%m')