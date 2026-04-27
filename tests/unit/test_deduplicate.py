"""Tests for deduplication logic."""
from datetime import datetime, timezone

import pytest

from pipelines.ingest.schema import JobPosting
from pipelines.transform.deduplicate import deduplicate_postings


def _make_posting(idx: int, title="Engineer", company="Acme", override_time=None) -> JobPosting:
    return JobPosting(
        id=f"test_{idx}",
        title=title,
        company=company,
        location="Remote",
        description=f"desc {idx}",
        posted_at=override_time or datetime(2026, 4, 1, 9, 0, 0, tzinfo=timezone.utc),
        source="test",
    )


def test_deduplicate_removes_exact_duplicates():
    postings = [_make_posting(i) for i in range(5)]
    # All same title+company+posted_at => only 1 should remain
    result = deduplicate_postings(postings)
    assert len(result) == 1


def test_deduplicate_keeps_different_postings():
    postings = [
        _make_posting(1, title="Engineer A"),
        _make_posting(2, title="Engineer B"),
        _make_posting(3, title="Engineer C"),
    ]
    result = deduplicate_postings(postings)
    assert len(result) == 3


def test_deduplicate_different_companies_kept():
    postings = [
        _make_posting(1, company="CompanyA"),
        _make_posting(2, company="CompanyB"),
    ]
    result = deduplicate_postings(postings)
    assert len(result) == 2


def test_deduplicate_empty_list():
    assert deduplicate_postings([]) == []


def test_deduplicate_different_dates_kept():
    t1 = datetime(2026, 4, 1, tzinfo=timezone.utc)
    t2 = datetime(2026, 4, 2, tzinfo=timezone.utc)
    postings = [
        _make_posting(1, override_time=t1),
        _make_posting(2, override_time=t2),
    ]
    result = deduplicate_postings(postings)
    assert len(result) == 2
