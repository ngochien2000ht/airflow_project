from airflow import DAG
from datetime import datetime, timedelta

class BaseDAG:
    """Base DAG class with common configurations"""
    
    default_args = {
        'owner': 'HotSea',
        'depends_on_past': False,
        # 'start_date': datetime(2025, 1, 1),
        'email_on_failure': True,
        'email_on_retry': False,
        'retries': 3,
        'retry_delay': timedelta(minutes=5)
    }

    def __init__(self, dag_id, description, params, schedule_interval=None, tags=None, additional_default_args=None,**kwargs):
        updated_default_args = self.default_args.copy()
        if additional_default_args:
            updated_default_args.update(additional_default_args)
        self.dag = DAG(
            dag_id,
            description,
            default_args=updated_default_args,
            schedule_interval=schedule_interval,
            tags=tags or [],
            catchup=False,
            params=params or None,
        )

    def get_dag(self):
        return self.dag