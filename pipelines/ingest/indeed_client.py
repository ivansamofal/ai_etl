from __future__ import annotations

import hashlib
import logging
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import List

import httpx

from pipelines.config import settings
from pipelines.ingest.schema import JobPosting

logger = logging.getLogger(__name__)

_SKILL_PATTERNS = [
    "Python", "SQL", "Spark", "PySpark", "Airflow", "Kafka", "dbt",
    "ClickHouse", "PostgreSQL", "Docker", "Kubernetes", "AWS", "GCP",
    "Azure", "Pandas", "Hadoop", "Hive", "Flink", "Scala", "Java",
    "Terraform", "Redis", "MongoDB", "Elasticsearch",
]


def _extract_skills_from_text(text: str) -> List[str]:
    found = []
    for skill in _SKILL_PATTERNS:
        if re.search(rf"\b{re.escape(skill)}\b", text, re.IGNORECASE):
            found.append(skill)
    return found


def _posting_id(title: str, company: str, link: str) -> str:
    key = f"{title}|{company}|{link}"
    return "indeed_" + hashlib.sha256(key.encode()).hexdigest()[:12]


def _parse_rss_item(item: ET.Element, ns: dict) -> JobPosting:
    title_el = item.find("title")
    link_el = item.find("link")
    desc_el = item.find("description")
    pubdate_el = item.find("pubDate")

    title = title_el.text if title_el is not None else "Unknown"
    link = link_el.text if link_el is not None else ""
    description = desc_el.text if desc_el is not None else ""
    # Strip HTML tags from description
    clean_desc = re.sub(r"<[^>]+>", " ", description or "").strip()

    # Indeed RSS title format: "Job Title - Company Name - Location"
    parts = [p.strip() for p in title.split(" - ")]
    job_title = parts[0] if parts else title
    company = parts[1] if len(parts) > 1 else "Unknown"
    location = parts[2] if len(parts) > 2 else "Remote"

    remote = bool(re.search(r"\bremote\b", location, re.IGNORECASE))

    try:
        posted_at = parsedate_to_datetime(pubdate_el.text) if pubdate_el is not None else datetime.now(timezone.utc)
    except Exception:
        posted_at = datetime.now(timezone.utc)

    return JobPosting(
        id=_posting_id(job_title, company, link),
        title=job_title,
        company=company,
        location=location,
        remote=remote,
        skills=_extract_skills_from_text(clean_desc),
        description=clean_desc[:2000],
        posted_at=posted_at,
        source="indeed",
    )


def fetch_indeed_postings(
    rss_url: str | None = None,
    since: datetime | None = None,
) -> List[JobPosting]:
    """
    Fetch Indeed postings from the RSS feed.

    since — when provided, postings with posted_at before this timestamp are
    discarded.  RSS feeds always return a fixed window of recent items, so
    this filter mostly drops carry-over items from previous days.
    """
    from datetime import timezone as _tz

    url = rss_url or settings.indeed_rss_url
    postings: List[JobPosting] = []

    try:
        resp = httpx.get(url, timeout=30, follow_redirects=True)
        resp.raise_for_status()
    except httpx.HTTPError as exc:
        logger.warning("Indeed RSS fetch failed: %s — using empty list", exc)
        return []

    try:
        root = ET.fromstring(resp.text)
    except ET.ParseError as exc:
        logger.warning("Indeed RSS parse error: %s", exc)
        return []

    since_utc = since.replace(tzinfo=_tz.utc) if (since and since.tzinfo is None) else since
    ns: dict = {}
    skipped = 0

    for item in root.iter("item"):
        try:
            posting = _parse_rss_item(item, ns)
        except Exception as exc:
            logger.warning("Could not parse Indeed item: %s", exc)
            continue

        if since_utc is not None:
            posted_utc = posting.posted_at
            if posted_utc.tzinfo is None:
                posted_utc = posted_utc.replace(tzinfo=_tz.utc)
            if posted_utc < since_utc:
                skipped += 1
                continue

        postings.append(posting)

    if skipped:
        logger.info("Indeed: skipped %d postings older than watermark", skipped)
    logger.info("Indeed: fetched %d postings", len(postings))
    return postings
