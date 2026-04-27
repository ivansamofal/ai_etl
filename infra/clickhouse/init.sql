-- ClickHouse initialization: staging + DWH tables

CREATE DATABASE IF NOT EXISTS job_market;

-- Staging: raw deduplicated postings
CREATE TABLE IF NOT EXISTS job_market.stg_postings
(
    id              String,
    title           String,
    company         String,
    location        String,
    remote          UInt8,
    salary_min      Nullable(Float64),
    salary_max      Nullable(Float64),
    currency        String,
    skills          Array(String),
    experience_years Nullable(Float64),
    description     String,
    posted_at       DateTime,
    source          String,
    ingested_at     DateTime DEFAULT now(),
    _row_hash       Int64
) ENGINE = ReplacingMergeTree(_row_hash)
ORDER BY (source, id)
PARTITION BY toYYYYMM(posted_at);

-- Staging: exploded skills
CREATE TABLE IF NOT EXISTS job_market.stg_skills
(
    posting_id  String,
    skill       String,
    posted_at   DateTime,
    source      String
) ENGINE = MergeTree()
ORDER BY (posting_id, skill)
PARTITION BY toYYYYMM(posted_at);

-- Dimension: companies
CREATE TABLE IF NOT EXISTS job_market.dim_companies
(
    company_id      String,
    name            String,
    industry        String,
    size_estimate   String,
    updated_at      DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY company_id;

-- Dimension: skills
CREATE TABLE IF NOT EXISTS job_market.dim_skills
(
    skill_id    String,
    skill_name  String,
    category    String
) ENGINE = ReplacingMergeTree()
ORDER BY skill_id;

-- Dimension: locations
CREATE TABLE IF NOT EXISTS job_market.dim_locations
(
    location_id String,
    city        String,
    country     String,
    region      String
) ENGINE = ReplacingMergeTree()
ORDER BY location_id;

-- Fact: postings
CREATE TABLE IF NOT EXISTS job_market.fact_postings
(
    posting_id      String,
    title           String,
    company_id      String,
    location_id     String,
    remote          UInt8,
    salary_min      Nullable(Float64),
    salary_max      Nullable(Float64),
    currency        String,
    experience_years Nullable(Float64),
    posted_at       DateTime,
    source          String,
    ingested_at     DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree()
ORDER BY (source, posting_id)
PARTITION BY toYYYYMM(posted_at);

-- Fact: posting_skills (many-to-many)
CREATE TABLE IF NOT EXISTS job_market.fact_posting_skills
(
    posting_id  String,
    skill_id    String,
    posted_at   DateTime
) ENGINE = MergeTree()
ORDER BY (posting_id, skill_id)
PARTITION BY toYYYYMM(posted_at);

-- Mart: skill trends
CREATE TABLE IF NOT EXISTS job_market.mart_skill_trends
(
    skill           String,
    month           Date,
    posting_count   UInt64,
    avg_salary      Nullable(Float64),
    mom_growth_pct  Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (skill, month);

-- Mart: company hiring
CREATE TABLE IF NOT EXISTS job_market.mart_company_hiring
(
    company     String,
    month       Date,
    open_roles  UInt64,
    avg_salary  Nullable(Float64),
    top_skills  Array(String)
) ENGINE = ReplacingMergeTree()
ORDER BY (company, month);

-- Mart: salary bands
CREATE TABLE IF NOT EXISTS job_market.mart_salary_bands
(
    skill_combination   String,
    experience_level    String,
    p25_salary          Nullable(Float64),
    p50_salary          Nullable(Float64),
    p75_salary          Nullable(Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (skill_combination, experience_level);

-- Mart: remote trends
CREATE TABLE IF NOT EXISTS job_market.mart_remote_trends
(
    month           Date,
    remote_pct      Float64,
    top_remote_skills Array(String)
) ENGINE = ReplacingMergeTree()
ORDER BY month;
