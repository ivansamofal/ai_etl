"""
LinkedIn guest jobs scraper — no auth required.
Uses LinkedIn's undocumented guest API endpoints. May break if LinkedIn changes their HTML.
Searches PHP positions per country, respects rate limits.
"""
from __future__ import annotations

import hashlib
import logging
import re
import time
from datetime import datetime, timezone
from typing import List, Optional

import httpx
from bs4 import BeautifulSoup

from pipelines.config import settings
from pipelines.ingest.schema import JobPosting

logger = logging.getLogger(__name__)

_SEARCH_URL = (
    "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search"
    "?keywords={keywords}&location={location}&start={start}&count=25&f_TPR=r86400&f_WT=2"
)
_DETAIL_URL = "https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{job_id}"

_KNOWN_SKILLS = [
    "PHP", "Laravel", "Symfony", "WordPress", "MySQL", "PostgreSQL", "Redis",
    "Docker", "Kubernetes", "AWS", "GCP", "Azure", "REST", "API", "Git",
    "JavaScript", "TypeScript", "Vue", "React", "Python", "Linux", "CI/CD",
    "RabbitMQ", "Kafka", "Nginx", "Composer", "PHPUnit", "GraphQL", "MongoDB",
]


def _make_headers() -> dict:
    return {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.linkedin.com/jobs/search/",
    }


def _posting_id(job_id: str) -> str:
    return f"li_{job_id}"


def _extract_job_ids(html: str) -> List[str]:
    soup = BeautifulSoup(html, "lxml")
    ids = []
    for el in soup.find_all("div", attrs={"data-entity-urn": re.compile(r"jobPosting:\d+")}):
        urn = el["data-entity-urn"]
        match = re.search(r"jobPosting:(\d+)", urn)
        if match:
            ids.append(match.group(1))
    # fallback: li tags with data-occludable-job-id
    if not ids:
        for el in soup.find_all(attrs={"data-occludable-job-id": True}):
            ids.append(el["data-occludable-job-id"])
    # fallback: base-card links
    if not ids:
        for a in soup.find_all("a", href=re.compile(r"/jobs/view/(\d+)")):
            match = re.search(r"/jobs/view/(\d+)", a["href"])
            if match:
                ids.append(match.group(1))
    return list(dict.fromkeys(ids))


def _extract_skills(text: str) -> List[str]:
    found = []
    for skill in _KNOWN_SKILLS:
        if re.search(rf"\b{re.escape(skill)}\b", text, re.IGNORECASE):
            found.append(skill)
    return list(dict.fromkeys(found))


def _parse_detail_page(html: str, job_id: str, country: str) -> Optional[JobPosting]:
    soup = BeautifulSoup(html, "lxml")

    title_el = soup.find("h2", class_=re.compile(r"top-card-layout__title|job-title"))
    if not title_el:
        title_el = soup.find("h1")
    if not title_el:
        logger.warning("No title on LinkedIn job %s", job_id)
        return None
    title = title_el.get_text(strip=True)

    company_el = soup.find("a", class_=re.compile(r"topcard__org-name|company-name"))
    if not company_el:
        company_el = soup.find(class_=re.compile(r"topcard__org-name"))
    company = company_el.get_text(strip=True) if company_el else "Unknown"

    location_el = soup.find("span", class_=re.compile(r"topcard__flavor--bullet|job-location"))
    raw_location = location_el.get_text(strip=True) if location_el else country
    location = f"{raw_location}, {country}" if country.lower() not in raw_location.lower() else raw_location

    remote = any(w in (raw_location + title).lower() for w in ("remote", "hybrid", "удалённ", "дистанц"))

    combined_text = f"{title} {raw_location} {description}".lower()
    remote_worldwide = remote and any(w in combined_text for w in (
        "worldwide", "global", "anywhere", "any country", "any location",
        "all countries", "fully remote", "work from anywhere",
    ))

    desc_el = soup.find("div", class_=re.compile(r"description|show-more-less-html"))
    description = desc_el.get_text(" ", strip=True)[:3000] if desc_el else ""

    skills = _extract_skills(f"{title} {description}")

    criteria = soup.find_all("li", class_=re.compile(r"description__job-criteria-item"))
    experience_years: Optional[float] = None
    for c in criteria:
        text = c.get_text(" ", strip=True).lower()
        if "senior" in text or "5+" in text or "6+" in text:
            experience_years = 6.0
        elif "mid" in text or "3+" in text or "4+" in text:
            experience_years = 3.0
        elif "junior" in text or "1+" in text or "entry" in text:
            experience_years = 1.0
        elif "no experience" in text or "intern" in text:
            experience_years = 0.0

    time_el = soup.find("span", class_=re.compile(r"posted-time-ago|time-badge"))
    posted_at = datetime.now(timezone.utc)
    if time_el:
        t = time_el.get_text(strip=True).lower()
        from datetime import timedelta
        if "hour" in t or "minute" in t:
            posted_at = datetime.now(timezone.utc)
        elif "day" in t:
            m = re.search(r"(\d+)", t)
            days = int(m.group(1)) if m else 1
            posted_at = datetime.now(timezone.utc) - timedelta(days=days)
        elif "week" in t:
            m = re.search(r"(\d+)", t)
            weeks = int(m.group(1)) if m else 1
            posted_at = datetime.now(timezone.utc) - timedelta(weeks=weeks)

    return JobPosting(
        id=_posting_id(job_id),
        title=title,
        company=company,
        location=location,
        remote=remote,
        remote_worldwide=remote_worldwide,
        salary_min=None,
        salary_max=None,
        currency="USD",
        skills=skills,
        experience_years=experience_years,
        description=description,
        posted_at=posted_at,
        source="linkedin",
    )


def _fetch_for_query(
    client: httpx.Client,
    kw: str,
    location: str,
    limit: int,
) -> List[JobPosting]:
    """Fetch up to `limit` postings for a single keyword+location combination."""
    postings: List[JobPosting] = []
    seen_ids: set = set()
    start = 0
    max_pages = max(1, limit // 25 + 1)
    page = 0

    while len(postings) < limit and page < max_pages:
        url = _SEARCH_URL.format(
            keywords=kw.replace(" ", "%20"),
            location=location.replace(" ", "%20"),
            start=start,
        )
        try:
            resp = client.get(url)
            if resp.status_code in (429, 403, 401):
                logger.warning("LinkedIn rate limited for '%s' in %s (status %d)", kw, location, resp.status_code)
                break
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            logger.error("LinkedIn search failed for '%s' in %s: %s", kw, location, exc)
            break

        job_ids = _extract_job_ids(resp.text)
        if not job_ids:
            break

        for job_id in job_ids:
            if len(postings) >= limit:
                break
            if job_id in seen_ids:
                continue
            seen_ids.add(job_id)

            time.sleep(settings.hh_request_delay)
            detail_url = _DETAIL_URL.format(job_id=job_id)
            try:
                dresp = client.get(detail_url)
                if dresp.status_code in (429, 403, 401):
                    logger.warning("LinkedIn rate limited on detail page")
                    break
                dresp.raise_for_status()
            except httpx.HTTPError as exc:
                logger.warning("LinkedIn detail fetch failed %s: %s", job_id, exc)
                continue

            posting = _parse_detail_page(dresp.text, job_id, location)
            if posting:
                text = f"{posting.title} {posting.description}".lower()
                if kw.split()[0].lower() in text:  # match primary keyword
                    postings.append(posting)
                    logger.debug("LinkedIn scraped: %s @ %s (%s)", posting.title, posting.company, location)
                else:
                    logger.debug("Skipped (no keyword in title/desc): %s", posting.title)

        start += 25
        page += 1
        time.sleep(settings.hh_request_delay * 2)

    return postings


def fetch_linkedin_postings(
    keywords: str | None = None,
    countries: List[str] | None = None,
    companies: List[str] | None = None,
    max_per_country: int | None = None,
    since: Optional[datetime] = None,
) -> List[JobPosting]:
    """
    Scrape LinkedIn postings for given keywords across countries and/or specific companies.
    Company searches use "<company> <keyword>" as the search query.

    since — when provided, postings with posted_at before this timestamp are
    discarded after fetching.  LinkedIn's f_TPR=r86400 parameter already limits
    results to the last 24 hours, so since primarily filters carry-over items.
    """
    from datetime import timezone as _tz

    kw = keywords or settings.linkedin_keywords
    country_list = countries or [c.strip() for c in settings.linkedin_countries.split(",") if c.strip()]
    company_list = companies or [c.strip() for c in settings.linkedin_companies.split(",") if c.strip()]
    limit = max_per_country if max_per_country is not None else settings.linkedin_max_per_country
    since_utc = since.replace(tzinfo=_tz.utc) if (since and since.tzinfo is None) else since

    headers = _make_headers()
    all_postings: List[JobPosting] = []
    seen_posting_ids: set = set()

    def _add(postings: List[JobPosting]) -> None:
        for p in postings:
            if p.id not in seen_posting_ids:
                if since_utc is not None:
                    posted = p.posted_at if p.posted_at.tzinfo else p.posted_at.replace(tzinfo=_tz.utc)
                    if posted < since_utc:
                        continue
                seen_posting_ids.add(p.id)
                all_postings.append(p)

    with httpx.Client(timeout=20, follow_redirects=True, headers=headers) as client:
        # Search by country
        for country in country_list:
            logger.info("LinkedIn: '%s' in %s", kw, country)
            results = _fetch_for_query(client, kw, country, limit)
            _add(results)
            logger.info("LinkedIn: %d postings from %s", len(results), country)

        # Search by company name (worldwide)
        for company in company_list:
            query = f"{company} {kw}"
            logger.info("LinkedIn: company search '%s'", query)
            results = _fetch_for_query(client, query, "Worldwide", limit)
            _add(results)
            logger.info("LinkedIn: %d postings for company '%s'", len(results), company)

    logger.info("LinkedIn total: %d unique postings", len(all_postings))
    return all_postings
