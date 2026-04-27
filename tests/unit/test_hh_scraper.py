"""Tests for HH.ru HTML scraper — fully offline."""
from unittest.mock import MagicMock, patch

from pipelines.ingest.hh_scraper import (
    _get_vacancy_urls_from_list_page,
    _parse_salary,
    _parse_posted_at,
    _parse_vacancy_page,
    _posting_id,
)

_SAMPLE_LIST_HTML = """
<html><body>
  <a data-qa="serp-item__title-link" href="/vacancy/111111">Senior Python Engineer</a>
  <a data-qa="serp-item__title-link" href="/vacancy/222222">Data Engineer</a>
  <a data-qa="serp-item__title-link" href="https://hh.ru/vacancy/333333">ML Engineer</a>
</body></html>
"""

_SAMPLE_VACANCY_HTML = """
<html><body>
  <h1 data-qa="vacancy-title">Senior Data Engineer</h1>
  <a data-qa="vacancy-company-name">DataCorp</a>
  <div data-qa="vacancy-salary">150 000 — 250 000 руб.</div>
  <div data-qa="vacancy-view-location">Москва</div>
  <div data-qa="vacancy-view-employment-mode">Удалённая работа</div>
  <div data-qa="vacancy-experience">Опыт от 3 до 6 лет</div>
  <div data-qa="vacancy-description">
    Требуется опыт работы с Python, Airflow, Spark, ClickHouse, Docker.
    Разработка ETL-пайплайнов и аналитических решений.
  </div>
  <span data-qa="bloko-tag__text">Python</span>
  <span data-qa="bloko-tag__text">Apache Spark</span>
  <span data-qa="bloko-tag__text">Airflow</span>
  <p data-qa="vacancy-creation-time-redesigned">15 апреля 2026</p>
</body></html>
"""


def test_get_vacancy_urls_from_list_page():
    urls = _get_vacancy_urls_from_list_page(_SAMPLE_LIST_HTML)
    assert len(urls) == 3
    assert all("/vacancy/" in u for u in urls)
    assert all(u.startswith("http") for u in urls)


def test_get_vacancy_urls_no_duplicates():
    html = _SAMPLE_LIST_HTML + _SAMPLE_LIST_HTML  # doubled
    urls = _get_vacancy_urls_from_list_page(html)
    assert len(urls) == len(set(urls))


def test_parse_salary_range():
    min_s, max_s, currency = _parse_salary("150 000 — 250 000 руб.")
    assert min_s == 150000.0
    assert max_s == 250000.0
    assert currency == "RUB"


def test_parse_salary_from_only():
    min_s, max_s, currency = _parse_salary("от 100 000 USD")
    assert min_s == 100000.0
    assert max_s is None
    assert currency == "USD"


def test_parse_salary_empty():
    min_s, max_s, currency = _parse_salary("")
    assert min_s is None
    assert max_s is None


def test_parse_posted_at_today():
    from datetime import datetime, timezone
    result = _parse_posted_at("Сегодня, 14:32")
    assert isinstance(result, datetime)


def test_parse_posted_at_full_date():
    result = _parse_posted_at("15 апреля 2026")
    assert result.month == 4
    assert result.day == 15
    assert result.year == 2026


def test_parse_vacancy_page_fields():
    posting = _parse_vacancy_page(_SAMPLE_VACANCY_HTML, "https://hh.ru/vacancy/999")
    assert posting is not None
    assert posting.title == "Senior Data Engineer"
    assert posting.company == "DataCorp"
    assert posting.remote is True
    assert posting.salary_min == 150000.0
    assert posting.salary_max == 250000.0
    assert posting.experience_years == 4.5
    assert "Python" in posting.skills
    assert posting.source == "hh.ru"


def test_parse_vacancy_page_skills_from_tags():
    posting = _parse_vacancy_page(_SAMPLE_VACANCY_HTML, "https://hh.ru/vacancy/999")
    # Tag-extracted skills should appear
    assert "Python" in posting.skills
    assert "Apache Spark" in posting.skills or "Airflow" in posting.skills


def test_posting_id_from_url():
    pid = _posting_id("https://hh.ru/vacancy/123456")
    assert pid == "hh_123456"


def test_posting_id_fallback():
    pid = _posting_id("https://other.com/job/xyz")
    assert pid.startswith("hh_")


@patch("pipelines.ingest.hh_scraper.httpx.Client")
def test_fetch_scraper_empty_pages(mock_client_class):
    mock_client = MagicMock()
    mock_client_class.return_value.__enter__.return_value = mock_client
    mock_resp = MagicMock()
    mock_resp.text = "<html><body>No results</body></html>"
    mock_resp.raise_for_status = MagicMock()
    mock_client.get.return_value = mock_resp

    from pipelines.ingest.hh_scraper import fetch_hh_postings_scraper
    result = fetch_hh_postings_scraper(max_pages=1)
    assert result == []
