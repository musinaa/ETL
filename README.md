# KoboToolbox Data Warehouse ETL System

This project implements a complete data warehouse system for extracting, transforming, and loading data from a local KoboToolbox server into a PostgreSQL data warehouse, with a REST API for data access and Airflow for orchestration.

## Architecture

- **Data Source**: Local KoboToolbox server (http://localhost:8000)
- **API**: FastAPI service for querying Kobo data and warehouse data
- **ETL**: Apache Airflow DAG for automated ETL processes
- **Data Warehouse**: PostgreSQL with staging and warehouse schemas
- **Visualization**: Power BI Desktop connecting via ODBC

## Prerequisites

- Docker and Docker Compose
- Local KoboToolbox server running on port 8000
- KoboToolbox API token

## Setup Instructions

1. **Clone or copy the project to your workspace.**

2. **Configure Environment Variables:**
   - Edit `.env` file with your Kobo API token and other settings.

3. **Build and Start Services:**
   ```bash
   docker-compose up --build
   ```

4. **Initialize Airflow:**
   - Access Airflow web UI at http://localhost:8080
   - Default login: admin/admin (change in production)

5. **Run the ETL DAG:**
   - In Airflow UI, enable and trigger the `kobo_etl_dag`

6. **Access the API:**
   - API available at http://localhost:8001
   - Endpoints:
     - GET /forms: List Kobo forms
     - GET /forms/{form_uid}/submissions: Get submissions for a form
     - GET /warehouse/forms: Query staged forms
     - GET /warehouse/submissions: Query staged submissions
     - GET /warehouse/transformed: Query cleaned data

## Power BI Setup

1. **Install PostgreSQL ODBC Driver:**
   - Download and install from https://www.postgresql.org/ftp/odbc/versions/

2. **Configure ODBC Data Source:**
   - Open ODBC Data Source Administrator
   - Add System DSN: PostgreSQL Unicode
   - Configure: Server=localhost, Port=5433, Database=warehouse, User=warehouse_user, Password=warehouse_pass

3. **Connect in Power BI:**
   - Open Power BI Desktop
   - Get Data > ODBC
   - Select the configured DSN
   - Query tables: staging.forms, staging.submissions, warehouse.cleaned_submissions

4. **Sample Dashboard Ideas:**
   - Form submission counts over time
   - Data quality metrics (missing values, duplicates)
   - Aggregated survey responses

## Project Structure

```
ETL/
├── api/                 # FastAPI application
│   ├── Dockerfile
│   └── main.py
├── etl/                 # Airflow components
│   ├── dags/
│   │   └── kobo_etl_dag.py
│   ├── logs/
│   └── plugins/
├── database/            # Database schemas
│   └── schemas/
│       └── init.sql
├── config/              # Configuration files
├── docs/                # Documentation
├── tests/               # Test files
├── docker-compose.yml
├── requirements.txt
├── .env
└── README.md
```

## Security Notes

- Store API tokens and passwords securely (use environment variables)
- Use HTTPS in production
- Implement proper authentication for API endpoints
- Regularly rotate credentials

## Maintenance

- Monitor Airflow logs for ETL failures
- Backup PostgreSQL databases regularly
- Update dependencies periodically
- Test ETL processes with sample data

## Troubleshooting

- Ensure KoboToolbox server is running and accessible
- Check network connectivity between containers
- Verify API tokens and database credentials
- Review Airflow task logs for errors