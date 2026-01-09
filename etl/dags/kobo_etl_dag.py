from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import requests
import psycopg2
import json
import os
from dotenv import load_dotenv

load_dotenv()

default_args = {
    'owner': 'etl_user',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'kobo_etl_dag',
    default_args=default_args,
    description='ETL pipeline for KoboToolbox data',
    schedule_interval=timedelta(days=1),
    catchup=False,
)

KOBO_BASE_URL = os.getenv("KOBO_BASE_URL", "http://localhost:8000")
KOBO_API_TOKEN = os.getenv("KOBO_API_TOKEN")
DATABASE_URL = os.getenv("DATABASE_URL")

def extract_forms(**kwargs):
    headers = {"Authorization": f"Token {KOBO_API_TOKEN}"}
    response = requests.get(f"{KOBO_BASE_URL}/api/v2/assets", headers=headers)
    response.raise_for_status()
    data = response.json()
    forms = []
    for item in data['results']:
        forms.append({
            'uid': item['uid'],
            'name': item.get('name', ''),
            'description': item.get('settings', {}).get('description', '')
        })
    kwargs['ti'].xcom_push(key='forms', value=forms)

def extract_submissions(**kwargs):
    forms = kwargs['ti'].xcom_pull(key='forms', task_ids='extract_forms')
    headers = {"Authorization": f"Token {KOBO_API_TOKEN}"}
    all_submissions = []
    for form in forms:
        response = requests.get(f"{KOBO_BASE_URL}/api/v2/assets/{form['uid']}/data", headers=headers)
        response.raise_for_status()
        data = response.json()
        for item in data['results']:
            all_submissions.append({
                'form_uid': form['uid'],
                'id': item['_id'],
                'data': item,
                'submitted_at': item.get('_submission_time')
            })
    kwargs['ti'].xcom_push(key='submissions', value=all_submissions)

def load_staging(**kwargs):
    forms = kwargs['ti'].xcom_pull(key='forms', task_ids='extract_forms')
    submissions = kwargs['ti'].xcom_pull(key='submissions', task_ids='extract_submissions')
    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()
    # Load forms
    for form in forms:
        cur.execute("""
            INSERT INTO staging.forms (uid, name, description)
            VALUES (%s, %s, %s)
            ON CONFLICT (uid) DO UPDATE SET
                name = EXCLUDED.name,
                description = EXCLUDED.description
        """, (form['uid'], form['name'], form['description']))
    # Load submissions
    for sub in submissions:
        cur.execute("""
            INSERT INTO staging.submissions (form_uid, submission_data, submitted_at)
            VALUES (%s, %s, %s)
        """, (sub['form_uid'], json.dumps(sub['data']), sub['submitted_at']))
    conn.commit()
    cur.close()
    conn.close()

def transform_data(**kwargs):
    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()
    # Simple transformation: remove duplicates, handle missing values
    cur.execute("""
        INSERT INTO warehouse.cleaned_submissions (form_uid, submission_id, cleaned_data)
        SELECT DISTINCT s.form_uid, s.id, s.submission_data
        FROM staging.submissions s
        WHERE s.submission_data IS NOT NULL
    """)
    conn.commit()
    cur.close()
    conn.close()

extract_forms_task = PythonOperator(
    task_id='extract_forms',
    python_callable=extract_forms,
    dag=dag,
)

extract_submissions_task = PythonOperator(
    task_id='extract_submissions',
    python_callable=extract_submissions,
    dag=dag,
)

load_staging_task = PythonOperator(
    task_id='load_staging',
    python_callable=load_staging,
    dag=dag,
)

transform_task = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)

extract_forms_task >> extract_submissions_task >> load_staging_task >> transform_task