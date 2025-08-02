import os
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.models import Variable

class CustomPostgresOperator(PostgresOperator):
    def __init__(self, sql_file_path, *args, **kwargs):
        self.sql_file_path = sql_file_path
        
        # Get the project root directory from Airflow Variables
        project_root = os.environ.get('AIRFLOW_HOME', Variable.get("project_pwd", "/opt/airflow"))
        print(f"Project root directory: {project_root}")
        
        # Construct the full path to the SQL file
        full_sql_path = os.path.join(project_root, 'sql', self.sql_file_path)
        print(f"Full SQL file path: {full_sql_path}")
        
        # Read the SQL content from the file
        with open(full_sql_path, 'r') as sql_file:
            sql_content = sql_file.read()
        
        # Pass the SQL content to the parent PostgresOperator
        kwargs['sql'] = sql_content
        
        super().__init__(*args, **kwargs)

