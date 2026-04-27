"""Tests for JobPosting Pydantic schema."""
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from pipelines.ingest.schema import JobPosting, RawIngestionBatch

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"


def _fixture_postings():
    return json.loads((FIXTURES_DIR / "sample_postings.json").read_text())


def test_fixture_postings_load():
    records = _fixture_postings()
    postings = [JobPosting.model_validate(r) for r in records]
    assert len(postings) == 8


def test_posting_fields_required():
    with pytest.raises(Exception):
        JobPosting.model_validate({"id": "x"})  # missing required fields


def test_skills_deduplication():
    p = JobPosting(
        id="test_001",
        title="Engineer",
        company="Acme",
        location="Remote",
        skills=["Python", "python", "PYTHON", "SQL", "sql"],
        description="desc",
        posted_at=datetime.now(timezone.utc),
        source="test",
    )
    assert len(p.skills) == 2


def test_salary_swap():
    p = JobPosting(
        id="test_002",
        title="Engineer",
        company="Acme",
        location="Remote",
        salary_min=200000,
        salary_max=100000,
        description="desc",
        posted_at=datetime.now(timezone.utc),
        source="test",
    )
    assert p.salary_min <= p.salary_max


def test_row_hash_stable():
    posted = datetime(2026, 4, 1, 9, 0, 0, tzinfo=timezone.utc)
    p1 = JobPosting(
        id="h1", title="Engineer", company="X", location="Y",
        description="d", posted_at=posted, source="test",
    )
    p2 = JobPosting(
        id="h2", title="Engineer", company="X", location="Y",
        description="different desc", posted_at=posted, source="test",
    )
    assert p1.row_hash() == p2.row_hash()


def test_raw_ingestion_batch_count():
    records = _fixture_postings()
    postings = [JobPosting.model_validate(r) for r in records]
    batch = RawIngestionBatch(date="2026-04-19", source="fixture", postings=postings)
    assert batch.count == len(postings)


def test_to_clickhouse_row():
    records = _fixture_postings()
    p = JobPosting.model_validate(records[0])
    row = p.to_clickhouse_row()
    assert "id" in row
    assert "skills" in row
    assert isinstance(row["remote"], int)
