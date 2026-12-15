"""Silver -> Gold: small tables shaped for the questions people ask."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

median = lambda c: F.percentile_approx(c, 0.5, 10_000)


def category_by_month(silver: DataFrame) -> DataFrame:
    """Which categories fill the trending list, and how well do they engage?"""
    share = Window.partitionBy("region", "trending_month")
    return (
        silver.groupBy("region", "trending_month", "category").agg(
            F.count("*").alias("trending_slots"), F.countDistinct("video_id").alias("videos"), median("views").alias("median_views"),
            F.round(100 * F.sum(F.col("likes") + F.col("comment_count")) / F.sum("views"), 2).alias("engagement_pct"))
        .withColumn("slot_share_pct", F.round(100 * F.col("trending_slots") / F.sum("trending_slots").over(share), 1))
        .orderBy("region", "trending_month", F.desc("trending_slots"))
    )


def video_lifetime(silver: DataFrame) -> DataFrame:
    """One row per video and region: how fast it trended and how long it stayed."""
    return (
        silver.groupBy("region", "video_id").agg(
            F.max_by("title", "trending_date").alias("title"), F.max_by("channel_title", "trending_date").alias("channel_title"),
            F.max_by("category", "trending_date").alias("category"), F.min("published_at").alias("published_at"),
            F.min("trending_date").alias("first_trended"), F.max("trending_date").alias("last_trended"),
            F.count("*").alias("days_trending"), F.max("views").alias("peak_views"))
        .withColumn("days_to_trend", F.datediff("first_trended", F.to_date("published_at")))
    )


def region_summary(silver: DataFrame, lifetime: DataFrame) -> DataFrame:
    per_region = lifetime.groupBy("region").agg(
        F.count("*").alias("videos"), F.countDistinct("channel_title").alias("channels"),
        median("days_trending").alias("median_days_trending"), F.round(F.avg("days_trending"), 1).alias("avg_days_trending"),
        median("days_to_trend").alias("median_days_to_trend"), median("peak_views").alias("median_peak_views"))
    days = silver.groupBy("region").agg(F.countDistinct("trending_date").alias("days_covered"), F.count("*").alias("trending_slots"))
    return days.join(per_region, "region").orderBy("region")


def channel_leaderboard(lifetime: DataFrame, top: int = 25) -> DataFrame:
    rank = Window.partitionBy("region").orderBy(F.desc("trending_slots"), F.desc("videos"), "channel_title")
    return (
        lifetime.groupBy("region", "channel_title").agg(
            F.sum("days_trending").alias("trending_slots"), F.count("*").alias("videos"), median("peak_views").alias("median_peak_views"))
        .withColumn("rank", F.row_number().over(rank)).filter(F.col("rank") <= top).orderBy("region", "rank")
    )
