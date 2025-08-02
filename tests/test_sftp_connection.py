from airflow import DAG
from airflow.providers.sftp.operators.sftp import SFTPOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 2, 5),
    'retries': 1
}

with DAG(
    dag_id='upload_file_to_sftp',
    default_args=default_args,
    schedule_interval=None,  # Chạy thủ công hoặc theo lịch
    catchup=False
) as dag:

    upload_file = SFTPOperator(
        task_id="upload_file",
        ssh_conn_id="sftp_default",  # ID kết nối đã tạo trong Airflow UI
        local_filepath="/opt/airflow/dags/files/my_file.csv",  # File trên máy Airflow
        remote_filepath="/home/sftp_user/uploads/my_file.csv",  # Nơi lưu trên SFTP
        operation="put",  # 'put' để upload file lên server
        create_intermediate_dirs=True  # Tạo thư mục nếu chưa có
    )

    upload_file
