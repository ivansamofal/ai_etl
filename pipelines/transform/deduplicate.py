from __future__ import annotations

import logging
from typing import List

import pandas as pd

from pipelines.ingest.schema import JobPosting

logger = logging.getLogger(__name__)


def deduplicate_postings(postings: List[JobPosting]) -> List[JobPosting]:
    """Deduplicate by (title, company, posted_at), keeping the first occurrence."""
    if not postings:
        return []

    records = [p.model_dump() for p in postings]
    df = pd.DataFrame(records)

    before = len(df)
    df["_dedup_key"] = (
        df["title"].str.strip().str.lower()
        + "|"
        + df["company"].str.strip().str.lower()
        + "|"
        + df["posted_at"].astype(str)
    )
    df = df.drop_duplicates(subset=["_dedup_key"], keep="first").drop(columns=["_dedup_key"])
    after = len(df)

    logger.info("Deduplication: %d → %d rows (removed %d)", before, after, before - after)

    return [JobPosting(**row) for row in df.to_dict(orient="records")]


def deduplicate_spark(postings: List[JobPosting]):
    """PySpark-based deduplication for large batches (>= PYSPARK_THRESHOLD)."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = SparkSession.builder.appName("JobMarketDedup").getOrCreate()
    records = [p.model_dump() for p in postings]

    # Convert datetime fields to strings for Spark compatibility
    for r in records:
        r["posted_at"] = r["posted_at"].isoformat()
        r["skills"] = list(r["skills"])

    df = spark.createDataFrame(records)
    df = df.withColumn(
        "_dedup_key",
        F.concat_ws(
            "|",
            F.lower(F.trim(F.col("title"))),
            F.lower(F.trim(F.col("company"))),
            F.col("posted_at"),
        ),
    )

    from pyspark.sql.window import Window

    window = Window.partitionBy("_dedup_key").orderBy(F.col("posted_at").asc())
    df = (
        df.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_dedup_key", "_rank")
    )

    result_rows = df.collect()
    spark.stop()

    import json
    from datetime import datetime

    postings_out = []
    for row in result_rows:
        row_dict = row.asDict()
        row_dict["posted_at"] = datetime.fromisoformat(row_dict["posted_at"])
        postings_out.append(JobPosting(**row_dict))

    return postings_out
