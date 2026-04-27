"""
Shared LlamaIndex setup: LLM, embedding model, and PGVectorStore.
Used by both the Airflow embed pipeline and the FastAPI RAG endpoints.
"""
from __future__ import annotations

from llama_index.core import Settings, VectorStoreIndex
from llama_index.embeddings.ollama import OllamaEmbedding
from llama_index.llms.ollama import Ollama
from llama_index.vector_stores.postgres import PGVectorStore

from pipelines.config import settings

EMBED_DIM = 768  # nomic-embed-text output dimension
_TABLE = "li_job_postings"


def get_llm() -> Ollama:
    return Ollama(
        model=settings.ollama_llm_model,
        base_url=settings.ollama_base_url,
        request_timeout=300.0,
    )


def get_embed_model() -> OllamaEmbedding:
    return OllamaEmbedding(
        model_name=settings.ollama_embed_model,
        base_url=settings.ollama_base_url,
    )


def get_vector_store(table_name: str = _TABLE) -> PGVectorStore:
    return PGVectorStore.from_params(
        host=settings.postgres_host,
        port=str(settings.postgres_port),
        database=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        table_name=table_name,
        embed_dim=EMBED_DIM,
    )


def configure() -> None:
    """Set global LlamaIndex LLM + embedding model."""
    Settings.llm = get_llm()
    Settings.embed_model = get_embed_model()


def get_index(table_name: str = _TABLE) -> VectorStoreIndex:
    configure()
    return VectorStoreIndex.from_vector_store(get_vector_store(table_name))
