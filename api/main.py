from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
import requests
import os
from typing import List, Optional
from pydantic import BaseModel
import psycopg2
from psycopg2.extras import RealDictCursor
import json

app = FastAPI(title="KoboToolbox Data Warehouse API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

KOBO_BASE_URL = os.getenv("KOBO_BASE_URL", "http://localhost:8000")
KOBO_API_TOKEN = os.getenv("KOBO_API_TOKEN")
DATABASE_URL = os.getenv("DATABASE_URL")

class Form(BaseModel):
    uid: str
    name: str
    description: str

class Submission(BaseModel):
    id: int
    form_uid: str
    data: dict

def get_db_connection():
    conn = psycopg2.connect(DATABASE_URL)
    return conn

@app.get("/forms", response_model=List[Form])
def list_forms():
    headers = {"Authorization": f"Token {KOBO_API_TOKEN}"}
    response = requests.get(f"{KOBO_BASE_URL}/api/v2/assets", headers=headers)
    if response.status_code != 200:
        raise HTTPException(status_code=response.status_code, detail="Failed to fetch forms")
    data = response.json()
    forms = []
    for item in data['results']:
        forms.append(Form(uid=item['uid'], name=item.get('name', ''), description=item.get('settings', {}).get('description', '')))
    return forms

@app.get("/forms/{form_uid}/submissions", response_model=List[Submission])
def get_submissions(form_uid: str, limit: int = Query(100, ge=1, le=1000), offset: int = Query(0, ge=0)):
    headers = {"Authorization": f"Token {KOBO_API_TOKEN}"}
    params = {"limit": limit, "offset": offset}
    response = requests.get(f"{KOBO_BASE_URL}/api/v2/assets/{form_uid}/data", headers=headers, params=params)
    if response.status_code != 200:
        raise HTTPException(status_code=response.status_code, detail="Failed to fetch submissions")
    data = response.json()
    submissions = []
    for item in data['results']:
        submissions.append(Submission(id=item['_id'], form_uid=form_uid, data=item))
    return submissions

@app.get("/warehouse/forms")
def query_forms():
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    cur.execute("SELECT * FROM staging.forms")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

@app.get("/warehouse/submissions")
def query_submissions(form_uid: Optional[str] = None, limit: int = 100, offset: int = 0):
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    if form_uid:
        cur.execute("SELECT * FROM staging.submissions WHERE form_uid = %s LIMIT %s OFFSET %s", (form_uid, limit, offset))
    else:
        cur.execute("SELECT * FROM staging.submissions LIMIT %s OFFSET %s", (limit, offset))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows

@app.get("/warehouse/transformed")
def query_transformed():
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    cur.execute("SELECT * FROM warehouse.cleaned_submissions")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows