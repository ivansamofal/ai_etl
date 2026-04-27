from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # ClickHouse
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 9000
    clickhouse_db: str = "job_market"
    clickhouse_user: str = "default"
    clickhouse_password: str = "clickhouse"

    # PostgreSQL / pgvector
    postgres_host: str = "localhost"
    postgres_port: int = 5433
    postgres_user: str = "jobmarket"
    postgres_password: str = "jobmarket"
    postgres_db: str = "job_market_vectors"

    # MinIO
    minio_endpoint: str = "http://localhost:9002"
    minio_root_user: str = "minioadmin"
    minio_root_password: str = "minioadmin"
    minio_raw_bucket: str = "raw-postings"

    # Ollama (local LLM — replaces Bedrock)
    ollama_base_url: str = "http://localhost:11434"
    ollama_llm_model: str = "llama3.1:8b"
    ollama_embed_model: str = "nomic-embed-text"
    embed_use_llm_summary: bool = False  # set True to summarize via LLM before embedding

    # AWS / Bedrock (legacy — disabled)
    bedrock_enabled: bool = False
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""
    aws_region: str = "us-east-1"
    bedrock_embeddings_model: str = "amazon.titan-embed-text-v2:0"
    bedrock_llm_model: str = "anthropic.claude-3-5-sonnet-20241022-v2:0"

    # HH.ru scraper
    hh_search_url: str = "https://hh.ru/search/vacancy?area=1&ored_clusters=true&search_period=7"
    hh_base_url: str = "https://hh.ru"
    hh_request_delay: float = 1.5   # seconds between requests to avoid rate limiting
    hh_max_pages: int = 5
    hh_max_postings: int = 10
    hh_title_keywords: str = "python,php,ai engineer,data engineer"  # comma-separated, case-insensitive
    hh_user_agent: str = (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    )

    # Indeed
    indeed_rss_url: str = "https://www.indeed.com/rss?q=python+data+engineer&sort=date"

    # LinkedIn
    linkedin_keywords: str = "PHP"
    linkedin_countries: str = "Poland,Germany,Netherlands,United Kingdom,Remote"
    linkedin_companies: str = ""  # comma-separated company names to search by
    linkedin_max_per_country: int = 20

    # Pipeline
    pyspark_threshold: int = 100_000
    raw_data_path: str = "/opt/airflow/raw"
    environment: str = "development"

    # Alerts
    slack_webhook_url: str = ""

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
