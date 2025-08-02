from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.hooks.postgres_hook import PostgresHook
from airflow.plugins_manager import AirflowPlugin
import pandas as pd
from sqlalchemy import create_engine

class CSVToPostgresOperator(BaseOperator):
    @apply_defaults
    def __init__(
        self,
        csv_path,
        postgres_conn_id,
        table_name,
        schema,
        *args,
        **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.csv_path = csv_path
        self.postgres_conn_id = postgres_conn_id
        self.table_name = table_name
        self.schema = schema
        self.hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)

    def execute(self, context):
        self.log.info(f"Starting CSVToPostgresOperator for {self.csv_path}")
        if not all([self.csv_path, self.table_name, self.schema]):
            raise ValueError("Missing required parameters: csv_path, table_name, or schema")

        try:
            conn_uri = self.hook.get_uri()
            engine = create_engine(conn_uri)

            self.log.info(f"Reading Excel file: {self.csv_path}")
            df = pd.read_csv(self.csv_path, dtype=str, na_filter=False)
            df.drop_duplicates(keep='first')
            df = df.map(lambda x: str(x).strip().replace('\n', ''))

            df.to_sql(name=self.table_name, con=engine, schema=self.schema, if_exists='append', index=False)

            self.log.info(f"Data successfully inserted into {self.schema}.{self.table_name} table.")
        except Exception as e:
            self.log.error(f"Error inserting data into {self.schema}.{self.table_name}: {str(e)}")
            raise
        finally:
            if 'engine' in locals():
                engine.dispose()

class ExcelToPostgresPlugin(AirflowPlugin):
    name = "csv_to_postgres"
    operators = [CSVToPostgresOperator]