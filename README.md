# Job Market Intelligence Platform

A production-quality ETL + RAG system that ingests job postings daily, transforms
them through a ClickHouse data warehouse, and exposes a chatbot to answer questions
like *"What skills are trending for Python data engineers right now?"*

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Apache Airflow                           │
│                                                                 │
│  dag_ingest (08:00) ──► dag_transform (09:00)                   │
│       │                       │                                 │
│  HH.ru + Indeed           Pandas/PySpark                        │
│  → raw/ JSON              → ClickHouse                          │
│                               │                                 │
│                        dag_dbt (10:00)                          │
│                        dbt run/test/docs                        │
│                               │                                 │
│                        dag_embed (11:00)                        │
│                        Bedrock → pgvector                       │
└─────────────────────────────────────────────────────────────────┘

┌──────────────────┐    ┌──────────────────┐    ┌──────────────┐
│   ClickHouse     │    │  PostgreSQL +    │    │    MinIO     │
│                  │    │  pgvector        │    │  (raw JSON)  │
│  stg_postings    │    │                  │    │              │
│  stg_skills      │    │ posting_         │    │  raw/hh/     │
│  dim_*           │    │ embeddings       │    │  raw/indeed/ │
│  fact_*          │    │ (HNSW index)     │    │              │
│  mart_*          │    │                  │    │              │
└──────────────────┘    └──────────────────┘    └──────────────┘

┌─────────────────────────────────────────────────────────────────┐
│                         FastAPI                                 │
│                                                                 │
│  GET  /health                                                   │
│  GET  /analytics/skill-trends?months=3&limit=20                 │
│  GET  /analytics/salary?skill=spark&experience=senior           │
│  GET  /analytics/companies?region=remote&limit=10               │
│  POST /chat   { question, filters }                             │
│         │                                                       │
│    pgvector similarity search → Bedrock Claude RAG              │
└─────────────────────────────────────────────────────────────────┘
```

---

## Quick Start

### 1. Prerequisites

- Docker + Docker Compose v2
- AWS credentials with Bedrock access (for embeddings + LLM)

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env — at minimum set your AWS credentials:
#   AWS_ACCESS_KEY_ID=...
#   AWS_SECRET_ACCESS_KEY=...
#   AWS_REGION=us-east-1
```

### 3. Start all services

```bash
docker compose up -d
```

This starts: Airflow (webserver + scheduler), ClickHouse, PostgreSQL+pgvector, MinIO, FastAPI.

Wait ~60 seconds for services to initialize, then:

| Service | URL | Credentials |
|---------|-----|-------------|
| Airflow UI | http://localhost:8080 | admin / admin |
| FastAPI docs | http://localhost:8000/docs | — |
| MinIO console | http://localhost:9001 | minioadmin / minioadmin |
| ClickHouse HTTP | http://localhost:8123 | default / clickhouse |

### 4. Trigger the pipeline manually

```bash
# Via Airflow UI: unpause DAGs in order:
#   dag_ingest → dag_transform → dag_dbt → dag_embed

# Or via CLI:
docker compose exec airflow-scheduler airflow dags trigger dag_ingest
```

### 5. Run tests (local dev)

```bash
pip install -r requirements.dev.txt
pytest tests/unit/ -v
```

---

## Project Structure

```
job-market-intelligence/
├── docker-compose.yml          # All services
├── Dockerfile.api              # FastAPI image
├── .env.example                # Documented env vars
├── requirements.api.txt        # API dependencies
├── requirements.dev.txt        # Dev/test dependencies
├── pytest.ini
│
├── dags/
│   ├── dag_ingest.py           # 08:00 — fetch raw postings
│   ├── dag_transform.py        # 09:00 — clean + load to ClickHouse
│   ├── dag_dbt.py              # 10:00 — dbt run/test/docs
│   └── dag_embed.py            # 11:00 — embed new postings → pgvector
│
├── pipelines/
│   ├── config.py               # pydantic-settings
│   ├── ingest/
│   │   ├── schema.py           # JobPosting + RawIngestionBatch models
│   │   ├── hh_client.py        # HH.ru REST client
│   │   └── indeed_client.py    # Indeed RSS client
│   ├── transform/
│   │   ├── deduplicate.py      # Pandas + PySpark dedup
│   │   ├── normalize_skills.py # Canonical skill mapping
│   │   └── loader.py           # ClickHouse writer + mart refresh
│   └── embed/
│       ├── embedder.py         # Bedrock Titan + Claude summarizer
│       └── vector_store.py     # pgvector CRUD + similarity search
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/            # stg_postings, stg_skills
│       ├── dimensions/         # dim_companies, dim_skills, dim_locations
│       ├── facts/              # fact_postings, fact_posting_skills
│       └── marts/              # mart_skill_trends, mart_company_hiring,
│                               # mart_salary_bands, mart_remote_trends
│
├── api/
│   ├── main.py
│   ├── routers/
│   │   ├── analytics.py        # /analytics/* endpoints
│   │   └── chat.py             # POST /chat
│   └── rag/
│       ├── retriever.py        # pgvector similarity search
│       └── generator.py        # Bedrock Claude answer generation
│
├── infra/
│   ├── clickhouse/init.sql     # ClickHouse schema
│   └── postgres/init.sql       # pgvector schema + HNSW index
│
└── tests/
    ├── unit/
    │   ├── test_schema.py
    │   ├── test_normalize_skills.py
    │   ├── test_deduplicate.py
    │   ├── test_hh_client.py
    │   ├── test_indeed_client.py
    │   └── test_data_quality.py
    └── fixtures/
        └── sample_postings.json
```

---

## Example API Calls

### Health check
```bash
curl http://localhost:8000/health
# {"status":"ok","service":"job-market-intelligence"}
```

### Skill trends (last 3 months, top 20)
```bash
curl "http://localhost:8000/analytics/skill-trends?months=3&limit=20"
```

### Salary bands for senior Spark engineers
```bash
curl "http://localhost:8000/analytics/salary?skill=spark&experience=senior"
```

### Top hiring companies in remote roles
```bash
curl "http://localhost:8000/analytics/companies?region=remote&limit=10"
```

### RAG chatbot
```bash
curl -X POST http://localhost:8000/chat \
  -H "Content-Type: application/json" \
  -d '{
    "question": "What cloud skills do senior data engineers need?",
    "filters": { "remote": true, "experience_min": 3 }
  }'
```

**Response:**
```json
{
  "answer": "Based on 8 recent job postings, senior remote data engineers consistently need AWS (mentioned in 6/8 postings), followed by GCP and Azure. Terraform is frequently paired with cloud skills for infrastructure-as-code...",
  "sources": [
    { "posting_id": "hh_12345", "title": "Lead Data Engineer — Cloud", "company": "CloudNative Ltd." },
    { "posting_id": "fixture_004", "title": "Lead Data Engineer — Cloud", "company": "CloudNative Ltd." }
  ],
  "context_postings_used": 8
}
```

---

## Configuration Reference

| Variable | Description | Default |
|----------|-------------|---------|
| `CLICKHOUSE_HOST` | ClickHouse hostname | `clickhouse` |
| `CLICKHOUSE_PASSWORD` | ClickHouse password | `clickhouse` |
| `POSTGRES_HOST` | PostgreSQL hostname | `postgres-vector` |
| `POSTGRES_PASSWORD` | PostgreSQL password | `jobmarket` |
| `AWS_ACCESS_KEY_ID` | AWS key for Bedrock | — |
| `AWS_SECRET_ACCESS_KEY` | AWS secret for Bedrock | — |
| `AWS_REGION` | Bedrock region | `us-east-1` |
| `PYSPARK_THRESHOLD` | Row count to switch to PySpark | `100000` |
| `SLACK_WEBHOOK_URL` | Optional Slack alerts on failure | — |
| `RAW_DATA_PATH` | Directory for raw JSON files | `/opt/airflow/raw` |

---

## dbt Models

| Layer | Model | Description |
|-------|-------|-------------|
| Staging | `stg_postings` | Cleaned, deduplicated postings |
| Staging | `stg_skills` | Exploded: one row per (posting, skill) |
| Dims | `dim_companies` | Company registry |
| Dims | `dim_skills` | Skill taxonomy (language/framework/cloud/tool) |
| Dims | `dim_locations` | Location with region classification |
| Facts | `fact_postings` | Core fact table with FK to dims |
| Facts | `fact_posting_skills` | Many-to-many posting ↔ skill |
| Marts | `mart_skill_trends` | Monthly skill demand + MoM growth |
| Marts | `mart_company_hiring` | Monthly hiring per company |
| Marts | `mart_salary_bands` | P25/P50/P75 salaries per skill + seniority |
| Marts | `mart_remote_trends` | Monthly remote % + top remote skills |

All PK columns have `not_null` + `unique` dbt tests. DAG fails if any test fails.

---

## RAG Pipeline Details

1. **Indexing**: Each posting is summarized (2-3 sentences via Bedrock Claude with prompt caching) then embedded with Amazon Titan Embeddings v2 (1536 dims). Stored in PostgreSQL with HNSW index.
2. **Retrieval**: Top-10 cosine similarity search with optional filters (`remote`, `skills`, `experience_min`). Recency boost (+0.05) for postings from the last 30 days.
3. **Generation**: Claude via Bedrock with system-prompt caching. Context limited to 4000 tokens. Source posting IDs included in response.
