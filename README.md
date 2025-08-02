# Apache Airflow on Linux

This project sets up Apache Airflow on a Linux system using Docker containers. It includes configuration files and instructions for running Airflow in a containerized environment.

## Project Structure

- **Files:**
  - `requirements.txt`: Python dependencies
  - `Dockerfile`: Docker image configuration
  - `docker-compose.yaml`: Docker Compose configuration
  - `entrypoint.sh`: Docker entrypoint script
  - `.env`: Environment variables

- **Folders:**
  - `dags/`: Airflow DAG files
  - `config/`: Configuration files
  - `plugins/`: Airflow plugins
  - `logs/`: Airflow logs (created during setup)
  - `sql/`: SQL files
  - `template/`: Templates files
  - `pgadmin/`: PGAdmin data (created during setup)

## Setup Instructions

### Prerequisites

- Docker and Docker Compose installed on your Linux system
- Git (optional, for cloning the repository)

### Step 1: Prepare the Environment
1. Clone the repository (if not already done):
<project-directory>
<repository-url>
2. Create necessary directories and set up the `.env` file:


### Step 2: Configure Environment Variables

Edit the `.env` file and add the following variables:

```
AIRFLOW_UID=50000
TEMPLATES_DIR

# PostgreSQL connection for Hotsea
DB_HOST
DB_USER
DB_PASSWORD

# PgAdmin
PGADMIN_DEFAULT_EMAIL
PGADMIN_DEFAULT_PASSWORD

# PostgreSQL airflow
POSTGRES_USER
POSTGRES_PASSWORD
POSTGRES_DB

# Airflow Web UI
_AIRFLOW_WWW_USER_USERNAME
_AIRFLOW_WWW_USER_PASSWORD
```

### Step 3: Run Docker Containers
1. Build Images
```
    docker compose build
```

2. Initialize Airflow:
```
   docker compose up airflow-init
```

3. Start Airflow services:
```
   docker compose up -d
```

## Database Connections

After starting Airflow, set up the following PostgreSQL database connections in the Airflow UI:

- `pg_standardized`
- `pg_bluesky_release`

To add these connections:
1. Open the Airflow web interface
2. Navigate to Admin > Connections
3. Click "Create" and fill in the connection details for each database

## Usage

Once set up, you can access the Airflow web interface to manage DAGs, monitor tasks, and configure additional settings.

## Troubleshooting

If you encounter any issues:
- Check Docker logs: `docker compose logs`
- Ensure all required files are present and correctly configured
- Verify that the specified directories exist and have appropriate permissions

## Contributing

[Include information about how to contribute to the project, if applicable]

## License

[Specify the license under which this project is released]