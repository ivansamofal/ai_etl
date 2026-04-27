# Job Market Intelligence Platform — Learning Guide

This document teaches you how the platform works, why it is built the way it is,
and how to write similar pipelines from scratch.

---

## Table of Contents

1. [Big Picture: What This System Does](#1-big-picture)
2. [Architecture Overview](#2-architecture-overview)
3. [Running the System](#3-running-the-system)
4. [Component Deep-Dives](#4-component-deep-dives)
   - [Data Ingestion (Scraping)](#41-data-ingestion)
   - [Airflow DAGs](#42-airflow-dags)
   - [ClickHouse & dbt](#43-clickhouse--dbt)
   - [Embeddings & LlamaIndex](#44-embeddings--llamaindex)
   - [FastAPI Endpoints](#45-fastapi-endpoints)
   - [PostgreSQL + pgvector](#46-postgresql--pgvector)
5. [Data Flow: End to End](#5-data-flow-end-to-end)
6. [How to Use the API](#6-how-to-use-the-api)
7. [Writing Your Own Pipeline](#7-writing-your-own-pipeline)
8. [Key Patterns to Learn](#8-key-patterns-to-learn)
9. [Troubleshooting Cheatsheet](#9-troubleshooting-cheatsheet)

---

## 1. Big Picture

The platform answers two questions:

**Analytical:** "What is happening in the job market?" — which skills are trending,
which companies are hiring, what salaries look like by role.

**Personal:** "Which jobs match my profile, and how do I apply?" — find the most
relevant postings for your CV and auto-generate personalized cover letters.

To answer these questions it needs to:
1. Collect job postings from external sources every day
2. Store and transform them into queryable structures
3. Turn raw text into semantic vectors so similarity search works
4. Expose everything via a REST API

---

## 2. Architecture Overview

```
External sources
  HH.ru (HTML scraping)          Indeed (RSS feed)
        │                               │
        └──────────┬────────────────────┘
                   │
            [dag_ingest]          runs at 08:00 UTC daily
            saves raw JSON to /raw/{source}/{date}.json
                   │
            [dag_transform]       runs at 09:00 UTC
            deduplicates → normalizes skills → loads to ClickHouse
                   │
            [dag_dbt]             runs at 10:00 UTC
            runs dbt models → builds dim/fact/mart tables in ClickHouse
                   │
            [dag_embed]           runs at 11:00 UTC
            summarizes with Ollama → embeds with nomic-embed-text
            → stores in PostgreSQL pgvector (via LlamaIndex)
                   │
              FastAPI :8000
              /analytics/*   reads ClickHouse mart tables
              /chat           LlamaIndex RAG over pgvector
              /profile/*      CV matching + cover letter generation
```

**Technology choices and why:**

| Technology | Role | Why |
|---|---|---|
| Apache Airflow | Orchestration | Industry standard for scheduled pipelines |
| ClickHouse | Analytics warehouse | Column-store, extremely fast for aggregations |
| dbt | SQL transformations | Version-controlled, testable SQL models |
| PostgreSQL + pgvector | Vector store | Full SQL + vector similarity in one DB |
| Ollama | Local LLM | No API keys, no cost, runs on your machine |
| LlamaIndex | RAG framework | Handles embed → store → retrieve → generate |
| FastAPI | REST API | Async Python, auto Swagger docs |
| Docker Compose | Infrastructure | One command to start everything |

---

## 3. Running the System

### First-time setup

```bash
# Start infrastructure
docker compose up -d

# Pull LLM models into Ollama (one-time, ~5 GB total)
docker compose exec ollama ollama pull llama3.1:8b
docker compose exec ollama ollama pull nomic-embed-text

# Apply database migrations
docker compose run --rm migrate

# Open Airflow UI
open http://localhost:8080      # admin / admin

# Open API docs
open http://localhost:8000/docs
```

### Daily operation (automatic after setup)

Airflow runs all 4 DAGs on a daily schedule. You can also trigger them manually
in the UI: Airflow → DAGs → click the ▶ "Trigger DAG" button.

Run them in order:
1. `dag_ingest`    — scrapes today's postings
2. `dag_transform` — cleans and loads to ClickHouse
3. `dag_dbt`       — rebuilds mart tables
4. `dag_embed`     — embeds postings for RAG

### Useful commands

```bash
# Check what is in ClickHouse
docker compose exec clickhouse clickhouse-client \
  --query "SELECT count() FROM job_market.stg_postings FINAL"

# Watch API logs live
docker compose logs -f api

# Restart just the API after code changes
docker compose restart api

# Check health
curl http://localhost:8000/health/db
```

---

## 4. Component Deep-Dives

### 4.1 Data Ingestion

**File:** `pipelines/ingest/hh_scraper.py`

HH.ru has no public API, so we scrape HTML. The scraper does two HTTP passes:

**Pass 1: List page** — fetches the search results page, extracts all vacancy URLs.
```python
# The search URL is configured in .env:
# HH_SEARCH_URL=https://hh.ru/search/vacancy?text=python&area=1
vacancy_urls = _get_vacancy_urls_from_list_page(html)
```

Multiple CSS selectors are tried in order because HH.ru changes their HTML
structure over time. The fallback catches any `/vacancy/<id>` link:
```python
for a in soup.find_all("a", attrs={"data-qa": "serp-item__title-link"}):  # primary
for a in soup.find_all("a", class_=re.compile(r"serp-item__title")):       # secondary
for a in soup.find_all("a", href=True):                                    # fallback
```

**Pass 2: Each vacancy page** — visits every URL, extracts structured fields.

The result is a `JobPosting` Pydantic model:
```python
class JobPosting(BaseModel):
    id: str               # "hh_12345678"
    title: str
    company: str
    salary_min: Optional[float]
    salary_max: Optional[float]
    skills: List[str]
    description: str
    posted_at: datetime
    source: str           # "hh.ru"
    _row_hash: int        # hash of all fields for deduplication
```

**Why Pydantic for ingestion?**
Pydantic validates every field on construction. If a posting has `salary_min = NaN`
(which ClickHouse rejects), the `@model_validator` catches it:
```python
@model_validator(mode="after")
def salary_order(self) -> "JobPosting":
    self.salary_min = _clean_float(self.salary_min)   # NaN → None
    self.salary_max = _clean_float(self.salary_max)
    ...
```
This means bad data never reaches the database.

**Idempotency:** The DAG checks if today's file already exists before scraping:
```python
if output_path.exists():
    logger.info("Already scraped today — skipping")
    return str(output_path)
```
Re-running the DAG on the same day is safe and fast.

---

### 4.2 Airflow DAGs

**Files:** `dags/dag_ingest.py`, `dag_transform.py`, `dag_dbt.py`, `dag_embed.py`

Airflow is a scheduler that runs Python functions (called *tasks*) in a defined order.
The modern way to write DAGs uses the `@dag` and `@task` decorators:

```python
from airflow.decorators import dag, task
from datetime import datetime

@dag(
    dag_id="my_pipeline",
    schedule="0 8 * * *",   # cron: 08:00 every day
    start_date=datetime(2026, 1, 1),
    catchup=False,           # don't backfill missed runs
)
def my_pipeline():

    @task()
    def extract() -> list:
        # return value is passed to the next task
        return fetch_data()

    @task()
    def load(data: list) -> int:
        return save_to_db(data)

    load(extract())   # this line defines the dependency order

my_pipeline()   # must be called at module level to register the DAG
```

**Key concepts:**

- Tasks communicate by **returning values** (XCom under the hood). Airflow
  serialises the return value to JSON, so only JSON-serialisable types work.
  That is why postings are passed as `List[dict]`, not `List[JobPosting]`.

- Imports go **inside tasks**, not at the top of the file. This is because Airflow
  parses the file on every scheduler heartbeat — a top-level import of ClickHouse
  or psycopg2 would try to connect before the containers are ready.

- The `ds` parameter is injected by Airflow as the execution date string
  (`"2026-04-20"`). Use it to make tasks date-aware:
  ```python
  @task()
  def load_raw(ds: str = None) -> dict:
      date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
  ```

- `on_failure_callback` lets you run code when a task fails — used here to post
  a Slack alert if `SLACK_WEBHOOK_URL` is configured.

**Pipeline ordering across DAGs:**

The 4 DAGs are scheduled at 08:00, 09:00, 10:00, 11:00 UTC. Each starts one hour
after the previous one finishes. This is simpler and more robust than using
`ExternalTaskSensor` (which waits for another DAG's execution by timestamp and
breaks when you trigger DAGs manually).

---

### 4.3 ClickHouse & dbt

**ClickHouse** is a column-oriented database optimised for analytics. Reads of
millions of rows are fast because it only reads the columns you ask for.

**Table engines matter:**

```sql
-- ReplacingMergeTree deduplicates rows with the same ORDER BY key
-- The version column (_row_hash) determines which row wins
CREATE TABLE stg_postings (
    id        String,
    title     String,
    ...
    _row_hash Int64
) ENGINE = ReplacingMergeTree(_row_hash)
ORDER BY (source, id);
```

After inserts, ClickHouse merges duplicates in the background. The `FINAL` keyword
forces a synchronous merge at query time:
```sql
SELECT count() FROM stg_postings FINAL   -- always consistent
SELECT count() FROM stg_postings         -- faster but may include soft-deleted rows
```

**dbt** transforms raw staging tables into business-ready models using SQL files.

The model hierarchy in this project:
```
stg_postings (raw)          ← reads from job_market_raw source
    ↓
fact_postings               ← cleaned, joined to company/location IDs
fact_posting_skills         ← exploded: one row per (posting, skill)
    ↓
mart_skill_trends           ← aggregated: monthly skill counts + salary
mart_company_hiring         ← aggregated: company hiring velocity
mart_salary_bands           ← salary percentiles by skill + experience
mart_remote_trends          ← % remote by month
```

Each model is a `.sql` file with a Jinja header:
```sql
{{ config(
    materialized='table',
    engine='ReplacingMergeTree()',
    order_by='(skill, month)'
) }}

SELECT
    skill,
    toStartOfMonth(posted_at) AS month,
    count()                   AS posting_count
FROM {{ ref('fact_posting_skills') }}   -- ref() creates a dependency
GROUP BY skill, month
```

`ref('model_name')` tells dbt this model depends on another model. dbt builds
the dependency graph and runs models in the correct order.

**Why the schema matters:** The `generate_schema_name` macro forces all models
into the `job_market` database. Without it, dbt appends folder names
(`job_market_staging`, `job_market_facts`, etc.) which don't match the tables
the API reads from:
```sql
-- macros/generate_schema_name.sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ target.schema }}   -- always use "job_market", ignore subfolder
{%- endmacro %}
```

---

### 4.4 Embeddings & LlamaIndex

**Files:** `pipelines/llm/client.py`, `pipelines/embed/embedder.py`

**What is an embedding?**
A list of ~768 numbers that encodes the *meaning* of a text. Two semantically
similar texts will have vectors close together in space. This powers similarity
search: "find jobs similar to my CV" becomes "find vectors near my CV vector".

**LlamaIndex** is a framework that handles the full RAG pipeline:
- Takes text documents
- Splits them (if long)
- Embeds each chunk
- Stores vectors in a database
- At query time: embeds the question, finds similar chunks, passes them to an LLM

**How this project uses it:**

Step 1 — configure global models once:
```python
from llama_index.core import Settings
from llama_index.llms.ollama import Ollama
from llama_index.embeddings.ollama import OllamaEmbedding

Settings.llm = Ollama(model="llama3.1:8b", base_url="http://ollama:11434")
Settings.embed_model = OllamaEmbedding(model_name="nomic-embed-text", ...)
```

Step 2 — create a vector store backed by PostgreSQL:
```python
from llama_index.vector_stores.postgres import PGVectorStore

vector_store = PGVectorStore.from_params(
    host="postgres-vector",
    database="job_market_vectors",
    table_name="li_job_postings",
    embed_dim=768,          # must match nomic-embed-text output
)
```

Step 3 — add documents:
```python
from llama_index.core import Document, VectorStoreIndex

index = VectorStoreIndex.from_vector_store(vector_store)
doc = Document(
    doc_id=posting.id,       # used for deduplication
    text=summary_text,       # what gets embedded
    metadata={"title": ..., "company": ..., "skills": ...}
)
index.insert(doc)
```

Step 4 — query:
```python
query_engine = index.as_query_engine(similarity_top_k=10)
response = query_engine.query("What Python skills are most demanded?")
print(str(response))           # LLM-generated answer
print(response.source_nodes)   # the 10 job postings used as context
```

**Why two models?**
- `nomic-embed-text` is a small model (274 MB) trained specifically to produce good
  embeddings. It is fast and accurate for similarity search.
- `llama3.1:8b` is a general LLM used to summarize postings and generate answers.
  Using it for embeddings would give 4096-dim vectors and be slow.

---

### 4.5 FastAPI Endpoints

**Files:** `api/main.py`, `api/routers/`

FastAPI automatically generates Swagger docs at `/docs`. Every endpoint you create
shows up there with a test form.

The structure:
```python
# api/routers/profile.py
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

router = APIRouter(prefix="/profile", tags=["profile"])

class ProfileRequest(BaseModel):   # request body schema
    cv_text: str

@router.post("")                   # POST /profile
def set_profile(req: ProfileRequest) -> dict:
    ...
    return {"status": "ok"}

@router.get("/matches")            # GET /profile/matches?top_n=20
def get_matches(top_n: int = 20) -> list:
    ...
```

Routers are registered in `api/main.py`:
```python
from api.routers import analytics, chat, profile

app.include_router(analytics.router)
app.include_router(chat.router)
app.include_router(profile.router)
```

**Error handling pattern:**
```python
from fastapi import HTTPException

if not result:
    raise HTTPException(status_code=404, detail="Not found")
```
FastAPI turns this into a proper JSON error response with the right HTTP status code.

---

### 4.6 PostgreSQL + pgvector

**pgvector** is a Postgres extension that adds a `vector` column type and vector
distance operators. The key operator is `<=>` (cosine distance):

```sql
-- Find 10 postings most similar to a query vector
SELECT posting_id, title, 1 - (embedding <=> '[0.1, 0.2, ...]'::vector) AS similarity
FROM li_job_postings
ORDER BY similarity DESC
LIMIT 10;
```

LlamaIndex does this automatically when you call `retriever.retrieve(query_text)`.
Under the hood it:
1. Embeds `query_text` using `nomic-embed-text`
2. Runs the SQL above against the `li_job_postings` table
3. Returns the results as `NodeWithScore` objects

The HNSW index makes this fast even with millions of vectors:
```sql
CREATE INDEX idx_embedding_hnsw
    ON posting_embeddings USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
```
HNSW = Hierarchical Navigable Small World. It trades a small amount of recall
accuracy for much faster approximate nearest-neighbour queries.

---

## 5. Data Flow: End to End

Here is exactly what happens when you run all 4 DAGs on a fresh day:

```
dag_ingest
  fetch_hh()
    → hh_scraper fetches https://hh.ru/search/vacancy?text=python...
    → paginates through up to HH_MAX_PAGES pages
    → for each vacancy URL: fetches the detail page, parses fields
    → validates each record against JobPosting (Pydantic)
    → saves to /raw/hh/2026-04-20.json   (list of dicts)
  fetch_indeed()
    → fetches RSS feed, parses items
    → saves to /raw/indeed/2026-04-20.json
  validate_schema()
    → re-validates all records, logs invalid count
  save_raw()
    → logs final stats

dag_transform
  load_raw()
    → reads both JSON files into memory
  deduplicate()
    → removes duplicate posting IDs using Pandas (or PySpark if >100k rows)
  normalize_skills()
    → maps skill aliases: "postgres" → "PostgreSQL", "py" → "Python", etc.
  load_to_dwh()
    → queries ClickHouse for existing IDs (SELECT id FROM stg_postings FINAL)
    → inserts only new rows into stg_postings
    → explodes skills array → inserts into stg_skills (one row per skill)

dag_dbt
  dbt_run()
    → runs all SQL models in dependency order:
      stg_postings → fact_postings → mart_skill_trends, etc.
    → each model does CREATE TABLE AS SELECT
  dbt_test()
    → checks not_null, unique, accepted_values constraints
  dbt_docs_generate()
    → builds HTML lineage graph

dag_embed
  find_new_postings()
    → reads today's JSON files
    → queries li_job_postings for already-indexed IDs
    → returns only the new ones
  embed_and_store()
    → for each new posting:
        summary = ollama llama3.1:8b.complete("Summarize: ...")
        index.insert(Document(text=summary, metadata={...}))
        → LlamaIndex embeds summary with nomic-embed-text (768 floats)
        → stores in PostgreSQL li_job_postings table
```

---

## 6. How to Use the API

Open `http://localhost:8000/docs` for an interactive UI.

### Step 1: Check data is loaded

```bash
curl http://localhost:8000/health/db
# {"clickhouse": {"status": "ok", "stg_postings_count": 105}, ...}
```

### Step 2: Explore analytics

```bash
# Top skills this month
curl http://localhost:8000/analytics/skill-trends | python3 -m json.tool

# Salary bands for Python roles
curl "http://localhost:8000/analytics/salary-bands"

# Which companies are hiring most
curl "http://localhost:8000/analytics/company-hiring"
```

### Step 3: Upload your CV

```bash
curl -X POST http://localhost:8000/profile \
  -H "Content-Type: application/json" \
  -d '{
    "cv_text": "Senior Python developer, 5 years experience. Skills: Python, FastAPI, PostgreSQL, Docker, ClickHouse, Kafka. Built data pipelines processing 10M events/day."
  }'
```

### Step 4: Find matching jobs

```bash
# Returns top 20 jobs ranked by similarity to your CV
curl "http://localhost:8000/profile/matches?top_n=20" | python3 -m json.tool
```

### Step 5: Generate a cover letter

```bash
# Use a posting_id from the matches response
curl -X POST http://localhost:8000/profile/cover-letter/hh_123456 \
  | python3 -m json.tool
```

### Step 6: Ask questions about the market

```bash
curl -X POST http://localhost:8000/chat \
  -H "Content-Type: application/json" \
  -d '{"question": "What are the most in-demand skills for data engineers?"}'
```

---

## 7. Writing Your Own Pipeline

Here is how to add a new data source (e.g., LinkedIn jobs via RSS):

### Step 1: Write the client

Create `pipelines/ingest/linkedin_client.py`:
```python
from __future__ import annotations
from typing import List
import httpx
from pipelines.ingest.schema import JobPosting

def fetch_linkedin_postings() -> List[JobPosting]:
    resp = httpx.get("https://www.linkedin.com/jobs/rss?keywords=python")
    # parse the feed...
    postings = []
    for item in feed.entries:
        postings.append(JobPosting(
            id=f"li_{item.id}",
            title=item.title,
            company=item.company,
            description=item.summary,
            source="linkedin",
            # ... other fields
        ))
    return postings
```

**Always return `List[JobPosting]`** — this is the contract that all downstream
code (transform, embed) expects. Never return raw dicts from a scraper.

### Step 2: Add to the ingest DAG

In `dags/dag_ingest.py`, add a new task:
```python
@task()
def fetch_linkedin(ds: str = None) -> str:
    from pipelines.ingest.linkedin_client import fetch_linkedin_postings

    date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    output_path = Path(RAW_DATA_PATH) / "linkedin" / f"{date_str}.json"

    if output_path.exists():            # idempotency check
        return str(output_path)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    postings = fetch_linkedin_postings()
    output_path.write_text(
        json.dumps([p.model_dump(mode="json") for p in postings], default=str)
    )
    return str(output_path)
```

### Step 3: Include the new source in transform

In `dag_transform.py`, `load_raw()` already iterates `("hh", "indeed")`.
Just add `"linkedin"` to the tuple:
```python
for source in ("hh", "indeed", "linkedin"):
```

That is all. The rest of the pipeline (deduplicate → ClickHouse → dbt → embed)
works automatically because it reads from the raw files without knowing which
source they came from.

### Step 4: Add a new analytics endpoint

Create `api/routers/sources.py`:
```python
from fastapi import APIRouter
from pipelines.config import settings
from clickhouse_driver import Client

router = APIRouter(prefix="/analytics/sources", tags=["analytics"])

@router.get("")
def postings_by_source() -> list:
    ch = Client(host=settings.clickhouse_host, ...)
    rows = ch.execute(
        "SELECT source, count() as cnt "
        "FROM job_market.stg_postings FINAL "
        "GROUP BY source ORDER BY cnt DESC"
    )
    return [{"source": r[0], "count": r[1]} for r in rows]
```

Register it in `api/main.py`:
```python
from api.routers import analytics, chat, profile, sources
app.include_router(sources.router)
```

### Step 5: Add a new dbt model

Create `dbt/models/marts/mart_source_comparison.sql`:
```sql
{{ config(materialized='table', engine='ReplacingMergeTree()', order_by='(source, month)') }}

SELECT
    source,
    toStartOfMonth(posted_at) AS month,
    count()                   AS posting_count,
    countIf(remote = 1)       AS remote_count,
    avg(salary_min)           AS avg_salary_min
FROM {{ ref('stg_postings') }}
GROUP BY source, month
```

Run `dbt run --select mart_source_comparison` to test it before the next
scheduled DAG run.

---

## 8. Key Patterns to Learn

### Pattern 1: Schema-first with Pydantic

Always define your data contract as a Pydantic model before writing any pipeline code.
This gives you free validation, serialisation, and documentation.

```python
from pydantic import BaseModel, model_validator
from typing import Optional
from datetime import datetime

class JobPosting(BaseModel):
    id: str
    title: str
    salary_min: Optional[float] = None

    @model_validator(mode="after")
    def clean(self) -> "JobPosting":
        if self.salary_min is not None and self.salary_min < 0:
            self.salary_min = None
        return self
```

### Pattern 2: Idempotent tasks

Every task should be safe to run twice without creating duplicates or errors.
The three techniques used here:

```python
# 1. File existence check (ingest)
if output_path.exists():
    return str(output_path)

# 2. Pre-insert ID deduplication (ClickHouse loader)
existing_ids = {row[0] for row in ch.execute("SELECT id FROM stg_postings FINAL")}
new = [p for p in postings if p.id not in existing_ids]

# 3. ON CONFLICT (PostgreSQL)
cur.execute("""
    INSERT INTO cover_letters (posting_id, content)
    VALUES (%s, %s)
    ON CONFLICT (posting_id) DO UPDATE SET content = EXCLUDED.content
""", (posting_id, content))
```

### Pattern 3: Imports inside Airflow tasks

```python
# WRONG — runs at parse time, before containers are ready
import clickhouse_driver
from pipelines.config import settings

@task()
def my_task():
    ...

# CORRECT — runs only when the task executes
@task()
def my_task():
    import clickhouse_driver
    from pipelines.config import settings
    ...
```

### Pattern 4: Separation of concerns

Each layer has a single job:
- **Scraper**: fetch and parse external HTML/RSS → return `List[JobPosting]`
- **Loader**: write `List[JobPosting]` to ClickHouse → return row count
- **Embedder**: embed `List[JobPosting]` into pgvector → return count
- **Router**: handle HTTP request → call a service function → return response

Business logic never lives in DAG files or router files. DAGs call pipeline
functions. Routers call service functions. This makes everything testable.

### Pattern 5: Configuration via environment variables

All configuration lives in `pipelines/config.py` using `pydantic-settings`:

```python
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    clickhouse_host: str = "localhost"    # default for local dev
    hh_max_postings: int = 10            # default, override in .env

settings = Settings()  # reads .env automatically
```

To change a setting:
- Edit `.env` for persistent changes
- Pass `SETTING_NAME=value` in `environment:` in `docker-compose.yml` for
  container-specific overrides (e.g., `CLICKHOUSE_HOST: clickhouse` overrides
  `localhost` inside Docker)

### Pattern 6: Versioned database migrations

Every schema change gets a versioned SQL file:
```
migrations/
  clickhouse/
    V001__initial_schema.sql
    V002__fix_nan_salary.sql
    V003__add_new_column.sql    ← your next change goes here
  postgres/
    V001__initial_schema.sql
    V002__llm_features.sql
```

The migration runner (`migrations/migrate.py`) tracks which versions have been
applied in a `schema_migrations` table. Re-running is safe — already-applied
migrations are skipped. This means deploying to a new server never loses
schema changes.

---

## 9. Troubleshooting Cheatsheet

| Symptom | Likely cause | Fix |
|---|---|---|
| API returns `"Database unavailable"` | ClickHouse not ready | `docker compose restart clickhouse`, wait 30s |
| Airflow task fails with `ModuleNotFoundError: pipelines` | Missing PYTHONPATH | Check `PYTHONPATH: /opt/airflow` in docker-compose |
| dbt models write to wrong schema | Missing macro | Check `dbt/macros/generate_schema_name.sql` exists |
| Mart tables empty after dbt run | Source table is empty | Run `dag_ingest` + `dag_transform` first |
| `integer overflow` in ClickHouse | `_row_hash` is `UInt64`, Java can't handle it | Column must be `Int64`, hash must be mapped to signed range |
| Embeddings endpoint returns 503 | Ollama not started or model not pulled | `docker compose exec ollama ollama pull llama3.1:8b` |
| `/profile/matches` returns empty | `dag_embed` not run yet | Trigger `dag_embed` in Airflow UI |
| HH.ru scraper gets 0 results | Rate limited or selector changed | Increase `HH_REQUEST_DELAY`, check selectors in `hh_scraper.py` |
| `NaN` values in salary fields | HH.ru returns empty salary strings | Already fixed by `_clean_float()` in `schema.py` |
| Migration fails `No module named 'pipelines'` | Missing `PYTHONPATH` in migrate service | Check `PYTHONPATH: /app` in migrate service env |

### Reading Airflow logs

1. Open `http://localhost:8080`
2. Click the DAG name
3. Click a task box (coloured square)
4. Click **Log** in the popup

The most useful log lines start with `INFO` or `ERROR` from your code.
Airflow's own scheduler logs are verbose — focus on lines from `pipelines.*`.

### Checking what is in the databases

```bash
# ClickHouse: row counts
docker compose exec clickhouse clickhouse-client --query "
  SELECT table, sum(rows) as rows
  FROM system.parts
  WHERE database = 'job_market' AND active
  GROUP BY table ORDER BY rows DESC
"

# PostgreSQL: check pgvector index
docker compose exec postgres-vector psql \
  -U jobmarket -d job_market_vectors \
  -c "SELECT count(*) FROM li_job_postings;"

# See what migrations have been applied
docker compose exec postgres-vector psql \
  -U jobmarket -d job_market_vectors \
  -c "SELECT * FROM schema_migrations ORDER BY applied_at;"
```
