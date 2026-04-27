from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import List, Optional

import httpx

from pipelines.config import settings
from pipelines.ingest.schema import JobPosting

logger = logging.getLogger(__name__)

_SEARCH_QUERIES = [
    "python data engineer",
    "data engineer",
    "python developer",
    "airflow spark",
]
_HH_DATE_FMT = "%Y-%m-%dT%H:%M:%S%z"


def _parse_salary(salary: Optional[dict]) -> tuple[Optional[float], Optional[float], str]:
    if not salary:
        return None, None, "RUB"
    return (
        float(salary.get("from") or 0) or None,
        float(salary.get("to") or 0) or None,
        salary.get("currency", "RUB"),
    )


def _extract_skills(snippet: dict) -> List[str]:
    """Heuristic: pull skills from requirement/responsibility text."""
    text = " ".join(
        filter(None, [snippet.get("requirement", ""), snippet.get("responsibility", "")])
    )
    known_skills = [
        "Python", "SQL", "Spark", "PySpark", "Airflow", "Kafka", "dbt",
        "ClickHouse", "PostgreSQL", "Docker", "Kubernetes", "AWS", "GCP",
        "Azure", "Pandas", "NumPy", "Hadoop", "Hive", "Flink", "Scala",
        "Java", "Go", "Redis", "Elasticsearch", "MongoDB", "Terraform",
    ]
    found = [s for s in known_skills if s.lower() in text.lower()]
    return found


def _vacancy_to_posting(vacancy: dict) -> JobPosting:
    salary_min, salary_max, currency = _parse_salary(vacancy.get("salary"))
    snippet = vacancy.get("snippet") or {}

    # Experience mapping
    exp_map = {
        "noExperience": 0.0,
        "between1And3": 2.0,
        "between3And6": 4.5,
        "moreThan6": 7.0,
    }
    exp_id = (vacancy.get("experience") or {}).get("id", "")
    experience_years = exp_map.get(exp_id)

    raw_area = vacancy.get("area") or {}
    location = raw_area.get("name", "Remote")

    schedule_id = (vacancy.get("schedule") or {}).get("id", "")
    remote = schedule_id in ("remote", "flyInFlyOut")

    posted_raw = vacancy.get("published_at", datetime.now(timezone.utc).isoformat())
    try:
        posted_at = datetime.strptime(posted_raw, _HH_DATE_FMT)
    except ValueError:
        posted_at = datetime.now(timezone.utc)

    return JobPosting(
        id=f"hh_{vacancy['id']}",
        title=vacancy.get("name", ""),
        company=(vacancy.get("employer") or {}).get("name", "Unknown"),
        location=location,
        remote=remote,
        salary_min=salary_min,
        salary_max=salary_max,
        currency=currency,
        skills=_extract_skills(snippet),
        experience_years=experience_years,
        description=f"{snippet.get('requirement', '')} {snippet.get('responsibility', '')}".strip(),
        posted_at=posted_at,
        source="hh.ru",
    )


def fetch_hh_postings(
    queries: Optional[List[str]] = None,
    per_page: int = 100,
    pages: int = 3,
) -> List[JobPosting]:
    queries = queries or _SEARCH_QUERIES
    postings: List[JobPosting] = []
    seen_ids: set = set()

    headers = {"User-Agent": settings.hh_api_user_agent}

    with httpx.Client(base_url=settings.hh_api_base_url, timeout=30) as client:
        for query in queries:
            for page in range(pages):
                try:
                    resp = client.get(
                        "/vacancies",
                        params={
                            "text": query,
                            "area": 1,  # Moscow — change or remove for wider search
                            "per_page": per_page,
                            "page": page,
                            "only_with_salary": False,
                        },
                        headers=headers,
                    )
                    resp.raise_for_status()
                    data = resp.json()
                except httpx.HTTPError as exc:
                    logger.warning("HH.ru request failed: %s", exc)
                    break

                items = data.get("items", [])
                if not items:
                    break

                for vacancy in items:
                    vid = vacancy.get("id")
                    if vid in seen_ids:
                        continue
                    seen_ids.add(vid)
                    try:
                        postings.append(_vacancy_to_posting(vacancy))
                    except Exception as exc:
                        logger.warning("Could not parse vacancy %s: %s", vid, exc)

                if data.get("pages", 1) <= page + 1:
                    break

    logger.info("HH.ru: fetched %d unique postings", len(postings))
    return postings
