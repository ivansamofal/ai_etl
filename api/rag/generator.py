"""
RAG answer generation using Ollama directly.
Retrieval is done upstream (retriever.py) with filters applied.
LlamaIndex is only used for embedding/retrieval, not generation.
"""
from __future__ import annotations

import logging
from typing import List

from pipelines.llm.client import get_llm

logger = logging.getLogger(__name__)

_QA_TEMPLATE = (
    "You are an expert job market analyst. "
    "Answer the question based ONLY on the job postings below. "
    "Be concise and cite specific job titles when relevant. "
    "If the context lacks enough information, say so clearly.\n\n"
    "Job postings:\n{context_str}\n\n"
    "Question: {query_str}\n"
    "Answer:"
)


def generate_answer(question: str, context_postings: List[dict]) -> dict:
    """Generate an answer from pre-filtered context postings using Ollama directly."""
    context_str = "\n\n".join(
        f"[{p['title']} @ {p['company']}]\n{p['summary_text']}"
        for p in context_postings
    )
    prompt = _QA_TEMPLATE.format(context_str=context_str, query_str=question)

    try:
        answer_text = get_llm().complete(prompt).text.strip()
    except Exception as exc:
        logger.error("LLM generation failed: %s", exc)
        answer_text = "Unable to generate an answer at this time."

    sources = [
        {"posting_id": p["posting_id"], "title": p["title"], "company": p["company"]}
        for p in context_postings
    ]

    return {
        "answer": answer_text,
        "sources": sources,
        "context_postings_used": len(sources),
    }
