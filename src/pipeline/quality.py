"""Gates between layers. A failed gate raises, which fails the Glue job, which stops the state machine."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

MAX_QUARANTINE_PCT = 5.0


class QualityError(RuntimeError):
    pass


def require(ok: bool, message: str) -> None:
    if not ok:
        raise QualityError(message)


def check_silver(raw: DataFrame, silver: DataFrame, quarantine: DataFrame, duplicates: DataFrame) -> dict:
    n = {"bronze": raw.count(), "silver": silver.count(), "quarantine": quarantine.count(), "duplicates": duplicates.count()}
    require(n["bronze"] > 0, "Bronze is empty")
    require(n["bronze"] == n["silver"] + n["quarantine"] + n["duplicates"], f"Rows are missing or multiplied: {n}")
    require(silver.select("region", "video_id", "trending_date").distinct().count() == n["silver"], "Silver key is not unique")
    pct = 100 * n["quarantine"] / n["bronze"]
    require(pct <= MAX_QUARANTINE_PCT, f"{pct:.1f}% of rows were quarantined (limit {MAX_QUARANTINE_PCT}%)")
    return n


def check_gold(silver: DataFrame, by_month: DataFrame, lifetime: DataFrame) -> None:
    slots = silver.count()
    require(by_month.agg(F.sum("trending_slots")).first()[0] == slots, "category_by_month does not add up to silver")
    require(lifetime.agg(F.sum("days_trending")).first()[0] == slots, "video_lifetime does not add up to silver")
