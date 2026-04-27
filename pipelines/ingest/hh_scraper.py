"""
HH.ru HTML scraper — no API key required.
Parses the vacancy list page, then fetches each vacancy page for full details.
"""
from __future__ import annotations

import hashlib
import logging
import re
import time
from datetime import datetime, timezone
from typing import List, Optional
from urllib.parse import urljoin, urlparse, parse_qs

import httpx
from bs4 import BeautifulSoup

from pipelines.config import settings
from pipelines.ingest.schema import JobPosting

logger = logging.getLogger(__name__)

_MONTHS_RU = {
    "января": 1, "февраля": 2, "марта": 3, "апреля": 4,
    "мая": 5, "июня": 6, "июля": 7, "августа": 8,
    "сентября": 9, "октября": 10, "ноября": 11, "декабря": 12,
}

_KNOWN_SKILLS = [
    "Python", "SQL", "Spark", "PySpark", "Airflow", "Kafka", "dbt",
    "ClickHouse", "PostgreSQL", "Docker", "Kubernetes", "AWS", "GCP",
    "Azure", "Pandas", "NumPy", "Hadoop", "Hive", "Flink", "Scala",
    "Java", "Go", "Redis", "Elasticsearch", "MongoDB", "Terraform",
    "FastAPI", "Django", "Flask", "Celery", "RabbitMQ", "Linux",
    "Git", "CI/CD", "Grafana", "Prometheus", "Airflow",
]


def _make_headers() -> dict:
    return {
        "User-Agent": settings.hh_user_agent,
        "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }


def _posting_id(vacancy_url: str) -> str:
    # Extract numeric vacancy id from URL like https://hh.ru/vacancy/123456
    match = re.search(r"/vacancy/(\d+)", vacancy_url)
    if match:
        return f"hh_{match.group(1)}"
    return "hh_" + hashlib.sha256(vacancy_url.encode()).hexdigest()[:10]


def _parse_salary(text: str) -> tuple[Optional[float], Optional[float], str]:
    """Parse salary string like '150 000 — 250 000 руб.' or 'от 100 000 USD'."""
    if not text:
        return None, None, "RUB"

    currency = "RUB"
    if "usd" in text.lower() or "$" in text:
        currency = "USD"
    elif "eur" in text.lower() or "€" in text:
        currency = "EUR"

    numbers = re.findall(r"[\d\s]+", text.replace("\u202f", "").replace("\xa0", ""))
    cleaned = [int(n.replace(" ", "")) for n in numbers if n.strip()]

    if len(cleaned) >= 2:
        return float(cleaned[0]), float(cleaned[1]), currency
    elif len(cleaned) == 1:
        if "от" in text or "from" in text.lower():
            return float(cleaned[0]), None, currency
        elif "до" in text or "up to" in text.lower():
            return None, float(cleaned[0]), currency
        return float(cleaned[0]), float(cleaned[0]), currency
    return None, None, currency


def _parse_posted_at(text: str) -> datetime:
    """Parse Russian date strings like '15 апреля 2026' or 'Сегодня'."""
    text = text.strip().lower()
    now = datetime.now(timezone.utc)

    if "сегодня" in text or "today" in text:
        return now
    if "вчера" in text or "yesterday" in text:
        from datetime import timedelta
        return now - timedelta(days=1)

    match = re.search(r"(\d{1,2})\s+(\w+)\s+(\d{4})", text)
    if match:
        day, month_str, year = int(match.group(1)), match.group(2), int(match.group(3))
        month = _MONTHS_RU.get(month_str, 1)
        try:
            return datetime(year, month, day, tzinfo=timezone.utc)
        except ValueError:
            pass

    return now


def _is_tech_skill(tag: str) -> bool:
    """Return True if a skill tag looks like a technical skill (not a soft skill)."""
    tag_lower = tag.lower()
    # Must match at least one known tech keyword
    tech_keywords = [s.lower() for s in _KNOWN_SKILLS] + [
        "sql", "api", "etl", "elt", "ml", "ai", "ci", "cd", "git", "linux",
        "bash", "shell", "rest", "grpc", "http", "json", "xml", "yaml",
        "data", "database", "pipeline", "warehouse", "lake", "stream",
        "batch", "cloud", "devops", "mlops", "spark", "hadoop", "hive",
        "airflow", "kafka", "flink", "dbt", "clickhouse", "postgres",
        "mysql", "oracle", "redis", "mongo", "elastic", "tableau", "bi",
    ]
    return any(kw in tag_lower for kw in tech_keywords)


def _extract_skills_from_text(text: str) -> List[str]:
    found = []
    for skill in _KNOWN_SKILLS:
        if re.search(rf"\b{re.escape(skill)}\b", text, re.IGNORECASE):
            found.append(skill)
    return list(dict.fromkeys(found))  # preserve order, dedupe


def _parse_vacancy_page(html: str, url: str) -> Optional[JobPosting]:
    """Extract all fields from a single vacancy page."""
    soup = BeautifulSoup(html, "lxml")

    # Title
    title_el = (
        soup.find("h1", {"data-qa": "vacancy-title"})
        or soup.find("h1", class_=re.compile(r"vacancy-title"))
    )
    if not title_el:
        logger.warning("No title found on %s", url)
        return None
    title = title_el.get_text(strip=True)

    # Company
    company_el = (
        soup.find(attrs={"data-qa": "vacancy-company-name"})
        or soup.find("a", class_=re.compile(r"company-name"))
    )
    company = company_el.get_text(strip=True) if company_el else "Unknown"

    # Salary
    salary_el = soup.find(attrs={"data-qa": "vacancy-salary"})
    salary_text = salary_el.get_text(" ", strip=True) if salary_el else ""
    salary_min, salary_max, currency = _parse_salary(salary_text)

    # Location
    location_el = (
        soup.find(attrs={"data-qa": "vacancy-view-location"})
        or soup.find(attrs={"data-qa": "vacancy-serp__vacancy-address"})
    )
    location = location_el.get_text(strip=True) if location_el else "Russia"

    # Remote flag
    schedule_el = soup.find(attrs={"data-qa": "vacancy-view-employment-mode"})
    schedule_text = schedule_el.get_text(strip=True).lower() if schedule_el else ""
    remote = "удалённ" in schedule_text or "remote" in schedule_text or "дистанц" in schedule_text

    # Experience
    exp_el = soup.find(attrs={"data-qa": "vacancy-experience"})
    exp_text = exp_el.get_text(strip=True) if exp_el else ""
    experience_years: Optional[float] = None
    if "без опыта" in exp_text or "no experience" in exp_text.lower():
        experience_years = 0.0
    elif re.search(r"1.{1,5}3\s*(год|лет|year)", exp_text):
        experience_years = 2.0
    elif re.search(r"3.{1,5}6\s*(год|лет|year)", exp_text):
        experience_years = 4.5
    elif "более 6" in exp_text or "6+" in exp_text or re.search(r"свыше\s*6", exp_text):
        experience_years = 7.0

    # Description
    desc_el = soup.find(attrs={"data-qa": "vacancy-description"})
    description = desc_el.get_text(" ", strip=True)[:3000] if desc_el else ""

    # Skills (key skills block) — only keep tags that match known tech skills
    skill_tags = soup.find_all(attrs={"data-qa": "bloko-tag__text"})
    if not skill_tags:
        skill_tags = soup.find_all(attrs={"data-qa": re.compile(r"skills")})

    raw_tags = [t.get_text(strip=True) for t in skill_tags if t.get_text(strip=True)]
    skills_from_tags = [t for t in raw_tags if _is_tech_skill(t)]
    skills_from_desc = _extract_skills_from_text(description)
    all_skills = list(dict.fromkeys(skills_from_tags + skills_from_desc))

    # Posted date
    date_el = (
        soup.find("p", attrs={"data-qa": "vacancy-creation-time-redesigned"})
        or soup.find(attrs={"data-qa": "vacancy-creation-time"})
        or soup.find("time")
    )
    date_text = ""
    if date_el:
        if date_el.get("datetime"):
            date_text = date_el["datetime"]
        else:
            date_text = date_el.get_text(strip=True)

    try:
        posted_at = datetime.fromisoformat(date_text) if "T" in date_text else _parse_posted_at(date_text)
    except Exception:
        posted_at = _parse_posted_at(date_text)

    return JobPosting(
        id=_posting_id(url),
        title=title,
        company=company,
        location=location,
        remote=remote,
        salary_min=salary_min,
        salary_max=salary_max,
        currency=currency,
        skills=all_skills,
        experience_years=experience_years,
        description=description,
        posted_at=posted_at,
        source="hh.ru",
    )


def _title_matches(title: str) -> bool:
    """Return True if the title contains at least one of the configured keywords.
    Empty keyword list means accept all titles."""
    raw = settings.hh_title_keywords.strip()
    if not raw:
        return True
    keywords = [k.strip().lower() for k in raw.split(",") if k.strip()]
    if not keywords:
        return True
    title_lower = title.lower()
    return any(kw in title_lower for kw in keywords)


def _get_vacancy_urls_from_list_page(html: str) -> List[str]:
    """Extract all vacancy URLs from a search results page."""
    soup = BeautifulSoup(html, "lxml")
    seen: set = set()
    urls = []

    def _add(href: str) -> None:
        if not href or "/vacancy/" not in href:
            return
        clean = re.sub(r"\?.*$", "", href)
        full = clean if clean.startswith("http") else urljoin(settings.hh_base_url, clean)
        if re.search(r"/vacancy/\d+", full) and full not in seen:
            seen.add(full)
            urls.append(full)

    # All known HH.ru vacancy link selectors
    for a in soup.find_all("a", attrs={"data-qa": "serp-item__title-link"}):
        _add(a.get("href", ""))
    for a in soup.find_all("a", attrs={"data-qa": "vacancy-serp__vacancy-title"}):
        _add(a.get("href", ""))
    for a in soup.find_all("a", class_=re.compile(r"serp-item__title")):
        _add(a.get("href", ""))

    # Final fallback: all links matching /vacancy/<digits>
    if not urls:
        for a in soup.find_all("a", href=True):
            _add(a["href"])

    return urls


def _next_page_url(html: str, current_url: str, page_num: int) -> Optional[str]:
    """Build URL for the next page by incrementing the `page` param."""
    soup = BeautifulSoup(html, "lxml")
    next_btn = soup.find("a", attrs={"data-qa": "pager-next"})
    if next_btn and next_btn.get("href"):
        href = next_btn["href"]
        return href if href.startswith("http") else urljoin(settings.hh_base_url, href)

    # Fallback: inject page= param into the current URL
    if "page=" in current_url:
        return re.sub(r"page=\d+", f"page={page_num}", current_url)
    sep = "&" if "?" in current_url else "?"
    return f"{current_url}{sep}page={page_num}"


def fetch_hh_postings_scraper(
    search_url: str | None = None,
    max_pages: int | None = None,
    max_postings: int | None = None,
    since: Optional[datetime] = None,
) -> List[JobPosting]:
    """
    Scrape HH.ru vacancy list + individual pages.
    Returns a list of JobPosting objects.

    since — when provided, pagination stops as soon as a posting older than
    this timestamp is encountered (HH.ru results are newest-first).  This
    cuts scraping time significantly on incremental daily runs.
    """
    start_url = search_url or settings.hh_search_url
    max_p = max_pages or settings.hh_max_pages
    limit = max_postings if max_postings is not None else settings.hh_max_postings
    headers = _make_headers()
    postings: List[JobPosting] = []
    seen_ids: set = set()

    if since:
        logger.info("HH.ru scraper: incremental mode, fetching postings newer than %s", since)

    with httpx.Client(timeout=20, follow_redirects=True, headers=headers) as client:
        current_url = start_url
        stop_early = False

        for page_num in range(max_p):
            if stop_early:
                break

            logger.info("Fetching list page %d: %s", page_num, current_url)
            try:
                resp = client.get(current_url)
                resp.raise_for_status()
            except httpx.HTTPError as exc:
                logger.error("List page fetch failed: %s", exc)
                break

            vacancy_urls = _get_vacancy_urls_from_list_page(resp.text)
            logger.info("Page %d: found %d vacancy URLs", page_num, len(vacancy_urls))

            if not vacancy_urls:
                logger.info("No vacancies on page %d — stopping", page_num)
                break

            for vac_url in vacancy_urls:
                if limit and len(postings) >= limit:
                    logger.info("Reached HH_MAX_POSTINGS limit (%d) — stopping", limit)
                    return postings

                vid = _posting_id(vac_url)
                if vid in seen_ids:
                    continue
                seen_ids.add(vid)

                time.sleep(settings.hh_request_delay)
                try:
                    vresp = client.get(vac_url)
                    vresp.raise_for_status()
                except httpx.HTTPError as exc:
                    logger.warning("Vacancy fetch failed %s: %s", vac_url, exc)
                    continue

                posting = _parse_vacancy_page(vresp.text, vac_url)
                if not posting:
                    continue

                # Early stopping: HH.ru is sorted newest-first. Once we hit a
                # posting older than the watermark the rest of the page (and all
                # later pages) will be older too — no need to keep scraping.
                if since is not None:
                    posted_utc = posting.posted_at
                    if posted_utc.tzinfo is None:
                        posted_utc = posted_utc.replace(tzinfo=timezone.utc)
                    since_utc = since if since.tzinfo else since.replace(tzinfo=timezone.utc)
                    if posted_utc < since_utc:
                        logger.info(
                            "Posting '%s' (%s) is older than watermark — stopping pagination",
                            posting.title, posting.posted_at,
                        )
                        stop_early = True
                        break

                if _title_matches(posting.title):
                    postings.append(posting)
                    logger.debug("Scraped: %s @ %s", posting.title, posting.company)
                else:
                    logger.debug("Skipped (title filter): %s", posting.title)

            # Prepare next page URL
            next_url = _next_page_url(resp.text, current_url, page_num + 1)
            if not next_url or next_url == current_url:
                break
            current_url = next_url
            time.sleep(settings.hh_request_delay)

    logger.info("HH.ru scraper: collected %d postings", len(postings))
    return postings
