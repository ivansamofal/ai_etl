"""Tests for HH.ru client parsing logic (offline — no real HTTP calls)."""
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from pipelines.ingest.hh_client import _vacancy_to_posting, _extract_skills


def _sample_vacancy() -> dict:
    return {
        "id": "12345",
        "name": "Python Data Engineer",
        "employer": {"name": "TechCorp"},
        "area": {"name": "Moscow"},
        "salary": {"from": 150000, "to": 250000, "currency": "RUB"},
        "experience": {"id": "between3And6"},
        "schedule": {"id": "remote"},
        "published_at": "2026-04-01T09:00:00+0300",
        "snippet": {
            "requirement": "Python Airflow Spark SQL",
            "responsibility": "Build data pipelines with Docker and Kubernetes",
        },
    }


def test_vacancy_to_posting_basic():
    vacancy = _sample_vacancy()
    posting = _vacancy_to_posting(vacancy)

    assert posting.id == "hh_12345"
    assert posting.title == "Python Data Engineer"
    assert posting.company == "TechCorp"
    assert posting.remote is True
    assert posting.salary_min == 150000.0
    assert posting.salary_max == 250000.0
    assert posting.currency == "RUB"
    assert posting.experience_years == 4.5
    assert posting.source == "hh.ru"


def test_vacancy_skills_extracted():
    vacancy = _sample_vacancy()
    posting = _vacancy_to_posting(vacancy)
    # Python, Airflow, Spark, SQL, Docker, Kubernetes should all be found
    assert "Python" in posting.skills
    assert "Airflow" in posting.skills


def test_extract_skills_from_snippet():
    snippet = {"requirement": "PySpark Apache Kafka experience required", "responsibility": ""}
    skills = _extract_skills(snippet)
    assert "Spark" in skills or "Kafka" in skills


def test_vacancy_missing_salary():
    vacancy = _sample_vacancy()
    vacancy["salary"] = None
    posting = _vacancy_to_posting(vacancy)
    assert posting.salary_min is None
    assert posting.salary_max is None


def test_vacancy_no_experience():
    vacancy = _sample_vacancy()
    vacancy["experience"] = {"id": "unknownLevel"}
    posting = _vacancy_to_posting(vacancy)
    assert posting.experience_years is None


@patch("pipelines.ingest.hh_client.httpx.Client")
def test_fetch_hh_postings_empty_response(mock_client_class):
    mock_client = MagicMock()
    mock_client_class.return_value.__enter__.return_value = mock_client
    mock_client.get.return_value.json.return_value = {"items": [], "pages": 1}
    mock_client.get.return_value.raise_for_status = MagicMock()

    from pipelines.ingest.hh_client import fetch_hh_postings

    result = fetch_hh_postings(queries=["python"], per_page=10, pages=1)
    assert result == []
