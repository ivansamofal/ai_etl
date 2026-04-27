"""
Embed job postings using Ollama (via LlamaIndex).
Replaces the previous Bedrock-based implementation.
"""
from __future__ import annotations

import logging
from typing import List

from llama_index.core import Document, VectorStoreIndex

from pipelines.ingest.schema import JobPosting
from pipelines.llm.client import configure, get_llm, get_vector_store

logger = logging.getLogger(__name__)

_SUMMARY_PROMPT = (
    "Summarize this job posting in 2-3 sentences. "
    "Focus on required skills, experience level, and key responsibilities. "
    "Output only the summary, no preamble.\n\n"
    "Title: {title}\nCompany: {company}\n"
    "Skills: {skills}\nDescription: {description}"
)

_PREAMBLE_PREFIXES = (
    "here is a",
    "here's a",
    "this job posting",
    "summary:",
)


def summarize_posting(posting: JobPosting) -> str:
    llm = get_llm()
    prompt = _SUMMARY_PROMPT.format(
        title=posting.title,
        company=posting.company,
        skills=", ".join(posting.skills),
        description=posting.description[:1500],
    )
    try:
        text = llm.complete(prompt).text.strip()
        # strip any preamble line the model adds despite instructions
        lines = text.splitlines()
        if lines and lines[0].lower().startswith(_PREAMBLE_PREFIXES):
            text = "\n".join(lines[1:]).strip()
        return text
    except Exception as exc:
        logger.warning("Summarize failed for %s: %s", posting.id, exc)
        return posting.description[:100]


def _get_text(posting: JobPosting) -> str:
    from pipelines.config import settings
    if settings.embed_use_llm_summary:
        return summarize_posting(posting)
    return posting.description[:100]


def embed_postings(postings: List[JobPosting]) -> int:
    """Embed postings into LlamaIndex PGVectorStore. Returns count indexed."""
    if not postings:
        return 0

    configure()
    index = VectorStoreIndex.from_vector_store(get_vector_store())

    count = 0
    for posting in postings:
        summary = _get_text(posting)
        doc = Document(
            doc_id=posting.id,
            text=summary,
            metadata={
                "posting_id": posting.id,
                "title": posting.title,
                "company": posting.company,
                "skills": ",".join(posting.skills),
                "remote": str(posting.remote),
                "salary_min": str(posting.salary_min or ""),
                "salary_max": str(posting.salary_max or ""),
                "currency": posting.currency or "",
                "source": posting.source,
            },
        )
        try:
            index.insert(doc)
            count += 1
            logger.debug("Indexed %s", posting.id)
        except Exception as exc:
            logger.warning("Failed to index %s: %s", posting.id, exc)

    logger.info("Embedded %d/%d postings", count, len(postings))
    return count


def embed_text(text: str) -> List[float]:
    """Embed a single string — used for query embedding in retrieval."""
    from pipelines.llm.client import get_embed_model
    return get_embed_model().get_text_embedding(text)
