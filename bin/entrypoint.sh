#!/bin/bash
set -e

# Chạy script tạo connection
python /opt/airflow/plugins/connection/connection_creator.py

# Chạy command gốc của Airflow
exec airflow "$@"