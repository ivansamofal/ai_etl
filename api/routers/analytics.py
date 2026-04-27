from __future__ import annotations

import logging
from typing import List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from pipelines.config import settings

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/analytics", tags=["analytics"])


def _safe_float(v) -> Optional[float]:
    """Return None for None, nan, or inf — all non-JSON-safe float values."""
    if v is None:
        return None
    try:
        f = float(v)
        import math
        return None if (math.isnan(f) or math.isinf(f)) else f
    except (TypeError, ValueError):
        return None


def _ch_client():
    from clickhouse_driver import Client

    return Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_db,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )


# ─── Response models ──────────────────────────────────────────────────────────

class SkillTrendRow(BaseModel):
    skill: str
    month: str
    posting_count: int
    avg_salary: Optional[float]
    mom_growth_pct: Optional[float]


class SalaryRow(BaseModel):
    skill: str
    experience_level: str
    p25_salary: Optional[float]
    p50_salary: Optional[float]
    p75_salary: Optional[float]


class CompanyRow(BaseModel):
    company: str
    month: str
    open_roles: int
    avg_salary: Optional[float]
    top_skills: List[str]


# ─── Endpoints ────────────────────────────────────────────────────────────────

@router.get("/skill-trends", response_model=List[SkillTrendRow])
def skill_trends(
    months: int = Query(default=3, ge=1, le=24),
    limit: int = Query(default=20, ge=1, le=100),
):
    client = _ch_client()
    try:
        rows = client.execute(
            f"""
            SELECT skill, toString(month) AS month_str, posting_count, avg_salary, mom_growth_pct
            FROM {settings.clickhouse_db}.mart_skill_trends
            WHERE month >= toStartOfMonth(now() - toIntervalMonth(%(months)s))
            ORDER BY posting_count DESC
            LIMIT %(limit)s
            """,
            {"months": months, "limit": limit},
        )
    except Exception as exc:
        logger.error("skill-trends query failed: %s", exc)
        if "Unknown table" in str(exc) or "doesn't exist" in str(exc):
            return []
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}")

    return [
        SkillTrendRow(
            skill=str(r[0]),
            month=str(r[1]),
            posting_count=int(r[2]),
            avg_salary=_safe_float(r[3]),
            mom_growth_pct=_safe_float(r[4]),
        )
        for r in rows
    ]


@router.get("/salary", response_model=List[SalaryRow])
def salary_bands(
    skill: str = Query(..., description="Canonical skill name, e.g. spark"),
    experience: Optional[str] = Query(default=None, description="junior/mid/senior"),
):
    client = _ch_client()
    params: dict = {"skill": f"%{skill}%"}
    exp_filter = ""
    if experience:
        exp_filter = "AND experience_level = %(experience)s"
        params["experience"] = experience

    try:
        rows = client.execute(
            f"""
            SELECT skill_combination, experience_level, p25_salary, p50_salary, p75_salary
            FROM {settings.clickhouse_db}.mart_salary_bands
            WHERE skill_combination LIKE %(skill)s
            {exp_filter}
            ORDER BY p50_salary DESC
            LIMIT 20
            """,
            params,
        )
    except Exception as exc:
        logger.error("salary query failed: %s", exc)
        if "Unknown table" in str(exc) or "doesn't exist" in str(exc):
            return []
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}")

    return [
        SalaryRow(
            skill=str(r[0]),
            experience_level=str(r[1]),
            p25_salary=_safe_float(r[2]),
            p50_salary=_safe_float(r[3]),
            p75_salary=_safe_float(r[4]),
        )
        for r in rows
    ]


@router.get("/companies", response_model=List[CompanyRow])
def companies(
    region: Optional[str] = Query(default=None),
    limit: int = Query(default=10, ge=1, le=50),
):
    client = _ch_client()

    region_filter = ""
    params: dict = {"limit": limit}
    if region:
        region_filter = "WHERE lower(company) LIKE %(region)s"
        params["region"] = f"%{region.lower()}%"

    try:
        rows = client.execute(
            f"""
            SELECT company, toString(month) AS month_str, open_roles, avg_salary, top_skills
            FROM {settings.clickhouse_db}.mart_company_hiring
            {region_filter}
            ORDER BY open_roles DESC
            LIMIT %(limit)s
            """,
            params,
        )
    except Exception as exc:
        logger.error("companies query failed: %s", exc)
        if "Unknown table" in str(exc) or "doesn't exist" in str(exc):
            return []
        raise HTTPException(status_code=503, detail=f"Database unavailable: {exc}")

    return [
        CompanyRow(
            company=str(r[0]),
            month=str(r[1]),
            open_roles=int(r[2]),
            avg_salary=_safe_float(r[3]),
            top_skills=[str(s) for s in r[4]],
        )
        for r in rows
    ]
