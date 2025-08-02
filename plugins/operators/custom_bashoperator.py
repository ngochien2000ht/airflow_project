import os
from airflow.operators.bash import BashOperator
from airflow.models import Variable

class CustomBashOperator(BashOperator):
    def __init__(self, file_sh, *args, **kwargs):
        self.file_sh = file_sh
        
        # Get the project root directory from Airflow Variables
        project_root = os.environ.get('AIRFLOW_HOME', Variable.get("project_pwd", "/opt/airflow"))
        print(f"Project root directory: {project_root}")
        
        file_sh = os.path.join(project_root, 'bin', self.file_sh)
        print(f"Full Sh file path: {file_sh}")
        
        # Read the SQL content from the file
        with open(file_sh, 'r') as sh_file:
            sh_content = sh_file.read()
        
        kwargs['bash_command'] = sh_content
        
        super().__init__(*args, **kwargs)
