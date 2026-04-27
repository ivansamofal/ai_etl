from __future__ import annotations

from typing import Dict, List

# Canonical form → list of variants (all lowercase)
_SKILL_ALIASES: Dict[str, List[str]] = {
    "spark": ["apache spark", "pyspark", "spark", "spark streaming", "spark sql"],
    "airflow": ["apache airflow", "airflow"],
    "kafka": ["apache kafka", "kafka", "confluent kafka"],
    "kubernetes": ["kubernetes", "k8s"],
    "dbt": ["dbt", "dbt-core", "data build tool"],
    "clickhouse": ["clickhouse", "click house"],
    "postgresql": ["postgresql", "postgres", "pg"],
    "python": ["python", "python3", "python 3"],
    "sql": ["sql", "ansi sql", "t-sql", "pl/sql"],
    "aws": ["aws", "amazon web services", "amazon aws"],
    "gcp": ["gcp", "google cloud", "google cloud platform"],
    "azure": ["azure", "microsoft azure"],
    "docker": ["docker", "docker container"],
    "terraform": ["terraform", "tf"],
    "hadoop": ["hadoop", "apache hadoop"],
    "hive": ["hive", "apache hive"],
    "flink": ["flink", "apache flink"],
    "pandas": ["pandas"],
    "scala": ["scala"],
    "java": ["java"],
    "redis": ["redis"],
    "mongodb": ["mongodb", "mongo"],
    "elasticsearch": ["elasticsearch", "elastic", "opensearch"],
}

# Build reverse lookup: lowercased variant → canonical
_ALIAS_MAP: Dict[str, str] = {}
for canonical, variants in _SKILL_ALIASES.items():
    for variant in variants:
        _ALIAS_MAP[variant.lower()] = canonical


def normalize_skill(skill: str) -> str:
    """Return canonical skill name or the original skill lowercased."""
    return _ALIAS_MAP.get(skill.strip().lower(), skill.strip().lower())


def normalize_skills(skills: List[str]) -> List[str]:
    """Normalize a list of skills, deduplicating after canonicalization."""
    seen: set = set()
    result = []
    for skill in skills:
        canonical = normalize_skill(skill)
        if canonical not in seen:
            seen.add(canonical)
            result.append(canonical)
    return result
