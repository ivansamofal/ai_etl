"""
Profile endpoints: store CV, find matching jobs, generate cover letters.
"""
from __future__ import annotations

import logging
from typing import List, Optional

import psycopg2
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from pipelines.config import settings
from pipelines.llm.client import get_index, get_llm

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/profile", tags=["profile"])


# ─── DB helpers ──────────────────────────────────────────────────────────────

def _pg():
    return psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def _get_cv() -> str:
    conn = _pg()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT cv_text FROM user_profiles ORDER BY updated_at DESC LIMIT 1")
            row = cur.fetchone()
        return row[0] if row else ""
    finally:
        conn.close()


# ─── Schemas ─────────────────────────────────────────────────────────────────

class ProfileRequest(BaseModel):
    cv_text: str


class JobMatch(BaseModel):
    posting_id: str
    title: str
    company: str
    summary: str
    skills: List[str]
    remote: bool
    score: float


class CoverLetterResponse(BaseModel):
    posting_id: str
    title: str
    company: str
    content: str


class CoverLetterBatchRequest(BaseModel):
    posting_ids: List[str]


# ─── Endpoints ───────────────────────────────────────────────────────────────

@router.post("", summary="Save your CV for job matching and cover letter generation")
def set_profile(req: ProfileRequest) -> dict:
    if not req.cv_text.strip():
        raise HTTPException(status_code=400, detail="cv_text cannot be empty")

    conn = _pg()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM user_profiles")
            cur.execute("INSERT INTO user_profiles (cv_text) VALUES (%s)", (req.cv_text,))
        conn.commit()
    finally:
        conn.close()

    return {"status": "ok", "message": "Profile saved. Use GET /profile/matches to find jobs."}


@router.get("", summary="Retrieve the stored CV")
def get_profile() -> dict:
    cv = _get_cv()
    if not cv:
        raise HTTPException(status_code=404, detail="No profile found. POST /profile first.")
    return {"cv_text": cv}


@router.get("/matches", response_model=List[JobMatch], summary="Find jobs matching your CV")
def get_matches(top_n: int = 20) -> List[JobMatch]:
    cv = _get_cv()
    if not cv:
        raise HTTPException(status_code=404, detail="No profile found. POST /profile first.")

    try:
        index = get_index()
        retriever = index.as_retriever(similarity_top_k=top_n)
        nodes = retriever.retrieve(cv)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Retrieval failed: {exc}")

    return [
        JobMatch(
            posting_id=n.metadata.get("posting_id", ""),
            title=n.metadata.get("title", ""),
            company=n.metadata.get("company", ""),
            summary=n.text,
            skills=[s for s in n.metadata.get("skills", "").split(",") if s],
            remote=n.metadata.get("remote", "False") == "True",
            score=round(n.score or 0.0, 4),
        )
        for n in nodes
    ]


_COVER_LETTER_PREAMBLE_PREFIXES = (
    "here is a",
    "here's a",
    "cover letter:",
    "dear hiring",
)


def _strip_preamble(text: str) -> str:
    lines = text.splitlines()
    if lines and lines[0].lower().startswith(_COVER_LETTER_PREAMBLE_PREFIXES):
        text = "\n".join(lines[1:]).strip()
    return text


def _cover_letter_prompt(cv: str, title: str, company: str, description: str, skills_str: str) -> str:
    return (
        f"You are writing a cover letter for a senior backend engineer.\n"
        f"Use the CV below.\n\n"
        f"Task:\n"
        f"Write a concise cover letter tailored for a Python backend / data / integration role.\n\n"
        f"Requirements:\n"
        f"- 70 to 90 words\n"
        f"- Professional but natural tone\n"
        f"- No clichés\n"
        f"- No exaggerated praise of the company\n"
        f"- No invented experience\n"
        f"- Do not claim Django if CV does not mention it\n"
        f"- Highlight only the most relevant experience:\n"
        f"  - event-driven systems\n"
        f"  - AWS SQS/Lambda/S3\n"
        f"  - FastAPI\n"
        f"  - data pipelines\n"
        f"  - fault tolerance\n"
        f"  - external integrations\n"
        f"- Show business value, not just technologies\n"
        f"- Avoid repeating the same words like 'experience', 'systems', 'pipelines'\n"
        f"- Output only the final cover letter\n\n"
        f"JOB POSTING:\n"
        f"Title: {title}\n"
        f"Company: {company}\n"
        f"Required skills: {skills_str}\n"
        f"Description:\n{description[:1500]}\n\n"
        f"CV:\n{cv[:2000]}"
    )


@router.post("/cover-letter/{posting_id}", response_model=CoverLetterResponse,
             summary="Generate a personalized cover letter for a job posting")
def generate_cover_letter(posting_id: str) -> CoverLetterResponse:
    cv = _get_cv()
    if not cv:
        raise HTTPException(status_code=404, detail="No profile found. POST /profile first.")

    # Fetch job details from ClickHouse
    from clickhouse_driver import Client
    ch = Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )
    rows = ch.execute(
        f"SELECT title, company, description, skills FROM {settings.clickhouse_db}.stg_postings"
        f" FINAL WHERE id = %(id)s LIMIT 1",
        {"id": posting_id},
    )
    if not rows:
        raise HTTPException(status_code=404, detail=f"Posting {posting_id} not found")

    title, company, description, skills = rows[0]
    skills_str = ", ".join(skills) if skills else "not specified"

    prompt = _cover_letter_prompt(cv, title, company, description, skills_str)

    try:
        content = _strip_preamble(get_llm().complete(prompt).text.strip())
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"LLM generation failed: {exc}")

    # Persist so the same letter isn't regenerated on every call
    conn = _pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO cover_letters (posting_id, title, company, content)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (posting_id) DO UPDATE
                    SET content = EXCLUDED.content, updated_at = NOW()
                """,
                (posting_id, title, company, content),
            )
        conn.commit()
    finally:
        conn.close()

    return CoverLetterResponse(
        posting_id=posting_id,
        title=title,
        company=company,
        content=content,
    )


@router.get("/cover-letter/{posting_id}", response_model=CoverLetterResponse,
            summary="Retrieve a previously generated cover letter")
def get_cover_letter(posting_id: str) -> CoverLetterResponse:
    conn = _pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT posting_id, title, company, content FROM cover_letters WHERE posting_id = %s",
                (posting_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        raise HTTPException(
            status_code=404,
            detail=f"No cover letter for {posting_id}. POST /profile/cover-letter/{posting_id} first.",
        )

    return CoverLetterResponse(posting_id=row[0], title=row[1], company=row[2], content=row[3])


@router.post("/cover-letters", response_model=List[CoverLetterResponse],
             summary="Generate cover letters for multiple job postings")
def generate_cover_letters_batch(req: CoverLetterBatchRequest) -> List[CoverLetterResponse]:
    if not req.posting_ids:
        raise HTTPException(status_code=400, detail="posting_ids cannot be empty")

    cv = _get_cv()
    if not cv:
        raise HTTPException(status_code=404, detail="No profile found. POST /profile first.")

    from clickhouse_driver import Client
    ch = Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )

    placeholders = ", ".join(f"%(id{i})s" for i in range(len(req.posting_ids)))
    params = {f"id{i}": pid for i, pid in enumerate(req.posting_ids)}
    rows = ch.execute(
        f"SELECT id, title, company, description, skills FROM {settings.clickhouse_db}.stg_postings"
        f" FINAL WHERE id IN ({placeholders})",
        params,
    )
    if not rows:
        raise HTTPException(status_code=404, detail="None of the provided posting IDs were found")

    llm = get_llm()
    results = []
    conn = _pg()
    try:
        for posting_id, title, company, description, skills in rows:
            skills_str = ", ".join(skills) if skills else "not specified"
            prompt = _cover_letter_prompt(cv, title, company, description, skills_str)
            try:
                content = _strip_preamble(llm.complete(prompt).text.strip())
            except Exception as exc:
                logger.error("LLM failed for posting %s: %s", posting_id, exc)
                content = f"Generation failed: {exc}"

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO cover_letters (posting_id, title, company, content)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (posting_id) DO UPDATE
                        SET content = EXCLUDED.content, updated_at = NOW()
                    """,
                    (posting_id, title, company, content),
                )
            conn.commit()
            results.append(CoverLetterResponse(
                posting_id=posting_id, title=title, company=company, content=content
            ))
    finally:
        conn.close()

    return results
