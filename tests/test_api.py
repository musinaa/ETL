import pytest
from fastapi.testclient import TestClient
from api.main import app

client = TestClient(app)

def test_list_forms():
    response = client.get("/forms")
    assert response.status_code == 200
    # Add more assertions based on mock data

def test_query_warehouse():
    response = client.get("/warehouse/forms")
    assert response.status_code == 200