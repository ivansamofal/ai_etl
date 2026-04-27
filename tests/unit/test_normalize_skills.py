"""Tests for skill normalization."""
import pytest

from pipelines.transform.normalize_skills import normalize_skill, normalize_skills


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("PySpark", "spark"),
        ("Apache Spark", "spark"),
        ("Spark", "spark"),
        ("Apache Airflow", "airflow"),
        ("K8s", "kubernetes"),
        ("Amazon Web Services", "aws"),
        ("Google Cloud Platform", "gcp"),
        ("dbt-core", "dbt"),
        ("Data Build Tool", "dbt"),
        ("PostgreSQL", "postgresql"),
        ("Pandas", "pandas"),
        ("SomeBrandNewTool", "somebrandnewtool"),  # falls back to lowercase
    ],
)
def test_normalize_skill(raw, expected):
    assert normalize_skill(raw) == expected


def test_normalize_skills_deduplicates():
    skills = ["Apache Spark", "PySpark", "Spark", "Python", "python"]
    result = normalize_skills(skills)
    assert result.count("spark") == 1
    assert result.count("python") == 1


def test_normalize_skills_preserves_order():
    skills = ["Python", "Airflow", "Kafka"]
    result = normalize_skills(skills)
    assert result == ["python", "airflow", "kafka"]


def test_normalize_skills_empty():
    assert normalize_skills([]) == []
