from __future__ import annotations

from typing import List, Optional

from pipelines.llm.client import get_index


def retrieve(
    question: str,
    top_k: int = 10,
    filter_remote: Optional[bool] = None,
    filter_skills: Optional[List[str]] = None,
    experience_min: Optional[float] = None,
) -> List[dict]:
    """Retrieve top-K similar postings from the LlamaIndex vector store."""
    index = get_index()
    retriever = index.as_retriever(similarity_top_k=top_k * 2)  # over-fetch for post-filtering
    nodes = retriever.retrieve(question)

    results = []
    for node in nodes:
        meta = node.metadata
        remote_val = meta.get("remote", "False") == "True"

        if filter_remote is not None and remote_val != filter_remote:
            continue

        if filter_skills:
            node_skills = {s.lower() for s in meta.get("skills", "").split(",") if s}
            if not any(s.lower() in node_skills for s in filter_skills):
                continue

        results.append({
            "posting_id": meta.get("posting_id", ""),
            "title": meta.get("title", ""),
            "company": meta.get("company", ""),
            "summary_text": node.text,
            "skill_tags": [s for s in meta.get("skills", "").split(",") if s],
            "remote": remote_val,
            "salary_min": float(meta["salary_min"]) if meta.get("salary_min") else None,
            "salary_max": float(meta["salary_max"]) if meta.get("salary_max") else None,
            "score": round(node.score or 0.0, 4),
        })

        if len(results) >= top_k:
            break

    return results
