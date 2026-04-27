"""Tests for Indeed RSS client parsing logic (offline)."""
import xml.etree.ElementTree as ET
from unittest.mock import MagicMock, patch

import pytest

from pipelines.ingest.indeed_client import _parse_rss_item, _extract_skills_from_text


_SAMPLE_RSS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Indeed Jobs</title>
    <item>
      <title>Senior Data Engineer - DataCorp - Remote</title>
      <link>https://www.indeed.com/viewjob?jk=abc123</link>
      <description>Python Airflow Spark Docker required. Work on ETL pipelines.</description>
      <pubDate>Mon, 01 Apr 2026 09:00:00 GMT</pubDate>
    </item>
    <item>
      <title>Junior Python Developer - StartupXYZ - New York, NY</title>
      <link>https://www.indeed.com/viewjob?jk=def456</link>
      <description>Pandas SQL PostgreSQL experience needed.</description>
      <pubDate>Tue, 02 Apr 2026 10:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>"""


def test_extract_skills_from_text():
    skills = _extract_skills_from_text("Python Airflow Spark Docker Kubernetes AWS GCP")
    assert "Python" in skills
    assert "Airflow" in skills
    assert "Spark" in skills


def test_parse_rss_item_remote():
    root = ET.fromstring(_SAMPLE_RSS)
    items = list(root.iter("item"))
    posting = _parse_rss_item(items[0], {})

    assert posting.title == "Senior Data Engineer"
    assert posting.company == "DataCorp"
    assert posting.remote is True
    assert posting.source == "indeed"
    assert "Python" in posting.skills


def test_parse_rss_item_not_remote():
    root = ET.fromstring(_SAMPLE_RSS)
    items = list(root.iter("item"))
    posting = _parse_rss_item(items[1], {})

    assert posting.company == "StartupXYZ"
    assert posting.remote is False


@patch("pipelines.ingest.indeed_client.httpx.get")
def test_fetch_indeed_http_error(mock_get):
    import httpx

    mock_get.side_effect = httpx.HTTPError("connection refused")

    from pipelines.ingest.indeed_client import fetch_indeed_postings

    result = fetch_indeed_postings()
    assert result == []


@patch("pipelines.ingest.indeed_client.httpx.get")
def test_fetch_indeed_parses_rss(mock_get):
    mock_resp = MagicMock()
    mock_resp.text = _SAMPLE_RSS
    mock_resp.raise_for_status = MagicMock()
    mock_get.return_value = mock_resp

    from pipelines.ingest.indeed_client import fetch_indeed_postings

    result = fetch_indeed_postings()
    assert len(result) == 2
