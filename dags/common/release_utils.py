import time
import requests
import logging
import json
from functools import wraps
import os
import psycopg2
import pandas as pd
from openpyxl import load_workbook
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from airflow.providers.postgres.hooks.postgres import PostgresHook
from colorama import Fore, Back, Style


def retry_on_exception(max_retries=3, delay=5):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            for attempt in range(max_retries):
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    if attempt == max_retries - 1:
                        raise
                    logging.warning(
                        f"Attempt {attempt + 1} failed. Retrying in {delay} seconds..."
                    )
                    time.sleep(delay)

        return wrapper

    return decorator


class BaseOperations:
    def __init__(self, connection_id):
        self.hook = PostgresHook(postgres_conn_id=connection_id)

    def execute_query(self, query, params=None):
        with self.hook.get_conn() as conn:
            conn.autocommit = True
            with conn.cursor() as cursor:
                cursor.execute(query, params)
                try:
                    results = cursor.fetchall()
                except psycopg2.ProgrammingError:
                    # This occurs when the query doesn't return any results
                    results = None
        return results


class HotseaOperations(BaseOperations):
    LOADER_URL = "http://172.16.7.13:3001/internal/data-integration/loaders/load"

    def push_data(self, schema, table):
        push_event_query = (
            "SELECT raw.bluesky_event_create_info('db_changed', %s, '');"
        )
        release_event_query = (
            "SELECT raw.bluesky_event_release('bluesky_event_v2');"
        )

        logging.info(f"Push data started for {schema}.{table}")
        self.execute_query(push_event_query, (f"'{schema}.{table}'",))
        print(push_event_query)
        self.execute_query(release_event_query)
        logging.info(f"Push data completed for {schema}.{table}")

    @retry_on_exception()
    def invoke_loader_api(self, loader_type_name, environment, schema, table):
        params = "dryRun=false"
        url = f"{self.LOADER_URL}/{environment}/{loader_type_name}?{params}"
        payload = {"schema": schema, "table": table}
        response = requests.post(url, json=payload)
        response.raise_for_status()
        logging.info(f"Loader API invoked successfully for {schema}.{table}")

        if response.status_code >= 400:
            raise Exception(
                f"Loader API failed with status code {response.status_code}: {response.text}"
            )

    def handle_data_loading(
        self, environment, loader_type_name, schema, table
    ):
        self.invoke_loader_api(loader_type_name, environment, schema, table)


class BlueskyOperations(BaseOperations):
    def wait_handle_loaded(self, environment, time_utc, schema, table):
        check_amount_query = f"""
            SELECT "action", bs_status, COUNT(*), environment 
            FROM {schema}.{table}
            WHERE created_at::timestamp >= '{time_utc}'::timestamp AND environment = '{environment}'
            GROUP BY "action", environment, bs_status;
        """
        query_failed = f"""
            SELECT id, "action", bs_response 
            FROM {schema}.{table}
            WHERE created_at::timestamp >= '{time_utc}'::timestamp AND environment = '{environment}' AND bs_status = 'fail';
        """

        logging.info(
            f"wait_handle_loaded: env={environment}, schema={schema}, table={table}"
        )

        start_time = time.time()
        timeout = 20*60

        while True:
            if time.time() - start_time > timeout:
                logging.error(f"Timeout waiting for data release.")
                self.update_bs_id_null(time_utc, schema, table)
                break

            records = self.execute_query(
                check_amount_query.format(schema=schema, table=table, time_utc=time_utc, environment=environment)    
            )
            logging.info(records)

            if all(
                status in ("success", "fail")
                for _, status, count, _ in records
                if count > 0
            ):
                fail_records = self.execute_query(
                    query_failed.format(schema=schema, table=table, time_utc=time_utc, environment=environment)
                )
                if fail_records:
                    logging.error("FAIL records:")
                    for fail_record in fail_records:
                        bs_response = (
                            json.loads(fail_record[2])
                            .get("response", {})
                            .get("text", "{}")
                        )
                        status_text = json.loads(bs_response).get(
                            "status", "Unknown status"
                        )
                        logging.error(
                            f"{Back.RED}{Fore.BLACK}{str(status_text)}{Style.RESET_ALL}"
                        )
                break
            elif not any(status == "loaded" for _, status, _, _ in records):
                logging.info(records)
            time.sleep(5)

        logging.info("Processing completed.")

    def update_bs_id_null(self, time_utc, schema, table):
        query= f"""
            UPDATE {schema}.{table}
            SET bs_id = NULL
            WHERE created_at::timestamp >= '{time_utc}'::timestamp AND bs_status = 'loaded';
        """
        self.execute_query(
            query.format(schema=schema, table=table, time_utc=time_utc)
            )
