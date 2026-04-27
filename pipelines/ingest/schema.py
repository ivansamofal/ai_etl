from __future__ import annotations

import math
from datetime import datetime
from typing import List, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


def _clean_float(v: Optional[float]) -> Optional[float]:
    """Replace NaN/inf with None."""
    if v is None:
        return None
    return None if (math.isnan(v) or math.isinf(v)) else v


class JobPosting(BaseModel):
    id: str
    title: str
    company: str
    location: str
    remote: bool = False
    remote_worldwide: bool = False
    salary_min: Optional[float] = None
    salary_max: Optional[float] = None
    currency: str = "USD"
    skills: List[str] = Field(default_factory=list)
    experience_years: Optional[float] = None
    description: str
    posted_at: datetime
    source: str

    @field_validator("skills", mode="before")
    @classmethod
    def dedupe_skills(cls, v: list) -> list:
        seen: set = set()
        result = []
        for skill in v:
            lower = skill.strip().lower()
            if lower and lower not in seen:
                seen.add(lower)
                result.append(skill.strip())
        return result

    @field_validator("title", "company", "location", mode="before")
    @classmethod
    def strip_whitespace(cls, v: str) -> str:
        return v.strip()

    @model_validator(mode="after")
    def salary_order(self) -> "JobPosting":
        self.salary_min = _clean_float(self.salary_min)
        self.salary_max = _clean_float(self.salary_max)
        self.experience_years = _clean_float(self.experience_years)
        if (
            self.salary_min is not None
            and self.salary_max is not None
            and self.salary_min > self.salary_max
        ):
            self.salary_min, self.salary_max = self.salary_max, self.salary_min
        return self

    def row_hash(self) -> int:
        import hashlib

        key = f"{self.title}|{self.company}|{self.posted_at.isoformat()}"
        # Mask to signed Int64 range so Java JDBC drivers don't overflow
        raw = int(hashlib.sha256(key.encode()).hexdigest()[:16], 16)
        return raw - (1 << 63) if raw >= (1 << 63) else raw

    def to_clickhouse_row(self) -> dict:
        return {
            "id": self.id,
            "title": self.title,
            "company": self.company,
            "location": self.location,
            "remote": int(self.remote),
            "remote_worldwide": int(self.remote_worldwide),
            "salary_min": self.salary_min,
            "salary_max": self.salary_max,
            "currency": self.currency,
            "skills": self.skills,
            "experience_years": self.experience_years,
            "description": self.description,
            "posted_at": self.posted_at,
            "source": self.source,
            "_row_hash": self.row_hash(),
        }


class RawIngestionBatch(BaseModel):
    date: str  # YYYY-MM-DD
    source: str
    postings: List[JobPosting]
    fetched_at: datetime = Field(default_factory=datetime.utcnow)
    count: int = 0

    @model_validator(mode="after")
    def set_count(self) -> "RawIngestionBatch":
        self.count = len(self.postings)
        return self
