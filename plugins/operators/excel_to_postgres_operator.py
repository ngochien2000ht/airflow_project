from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.hooks.postgres_hook import PostgresHook
from airflow.plugins_manager import AirflowPlugin
import pandas as pd
from sqlalchemy import create_engine

class ExcelToPostgresOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        excel_path,
        sheet_name,
        postgres_conn_id,
        table_name,
        schema,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.excel_path = excel_path
        self.sheet_name = sheet_name
        self.postgres_conn_id = postgres_conn_id
        self.table_name = table_name
        self.schema = schema
        self.hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)

    def execute(self, context):
        self.log.info(f"Starting ExcelToPostgresOperator for {self.excel_path}")
        if not all([self.excel_path, self.sheet_name, self.table_name, self.schema]):
            raise ValueError("Missing required parameters: excel_path, sheet_name, table_name, or schema")

        try:
            conn_uri = self.hook.get_uri()
            engine = create_engine(conn_uri)

            self.log.info(f"Reading Excel file: {self.excel_path}, Sheet: {self.sheet_name}")
            df = pd.read_excel(self.excel_path, sheet_name=self.sheet_name, dtype=str, na_filter=False)
            df = df.map(lambda x: str(x).strip().replace('\n', ''))

            if 'condition_up' in df.columns:
                self.log.info("Filtering data based on 'condition_up' column")
                df_filter = df[df['condition_up'].str.upper() == 'TRUE']
                df_insert = df_filter.drop(columns=['condition_up'])
            else:
                df_insert = df

            self.log.info(f"Inserting {len(df_insert)} rows into {self.schema}.{self.table_name}")
            df_insert.to_sql(name=self.table_name, con=engine, schema=self.schema, if_exists='replace', index=False)

            self.log.info(f"Data successfully inserted into {self.schema}.{self.table_name} table.")
            self.log.info(f"Source: {self.excel_path}, Sheet: {self.sheet_name}")
        except Exception as e:
            self.log.error(f"Error inserting data into {self.schema}.{self.table_name}: {str(e)}")
            raise
        finally:
            if 'engine' in locals():
                engine.dispose()

class ExcelToPostgresPlugin(AirflowPlugin):
    name = "excel_to_postgres"
    operators = [ExcelToPostgresOperator]