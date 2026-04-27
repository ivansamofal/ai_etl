from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from api.rag.generator import generate_answer
from api.rag.retriever import retrieve

router = APIRouter(prefix="/chat", tags=["chat"])


class ChatFilters(BaseModel):
    remote: Optional[bool] = None
    skills: Optional[List[str]] = None
    experience_min: Optional[float] = None


class ChatRequest(BaseModel):
    question: str
    filters: Optional[ChatFilters] = None


class PostingSource(BaseModel):
    posting_id: str
    title: str
    company: str


class ChatResponse(BaseModel):
    answer: str
    sources: List[PostingSource]
    context_postings_used: int


@router.post("", response_model=ChatResponse)
async def chat(req: ChatRequest) -> ChatResponse:
    if not req.question.strip():
        raise HTTPException(status_code=400, detail="Question cannot be empty")

    filters = req.filters or ChatFilters()
    try:
        context = retrieve(
            question=req.question,
            top_k=10,
            filter_remote=filters.remote,
            filter_skills=filters.skills,
            experience_min=filters.experience_min,
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Retrieval failed: {exc}")

    if not context:
        return ChatResponse(
            answer="No relevant job postings found for your query.",
            sources=[],
            context_postings_used=0,
        )

    try:
        result = generate_answer(req.question, context)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Generation failed: {exc}")

    return ChatResponse(**result)
