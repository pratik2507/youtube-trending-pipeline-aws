"""Bronze -> Silver: types, names, categories, duplicates. Bad rows go to quarantine with a reason."""
from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F

KEY = ["region", "video_id", "trending_date"]


def to_silver(raw: DataFrame, categories: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Return (silver, quarantine, duplicates). Together they account for every bronze row."""
    typed = raw.select(
        "region", F.trim("video_id").alias("video_id"), "trending_date",
        F.trim("title").alias("title"), F.trim("channel_title").alias("channel_title"),
        F.col("category_id").cast("int").alias("category_id"),
        F.to_timestamp("publish_time").alias("published_at"),
        *[F.col(c).cast("bigint").alias(c) for c in ("views", "likes", "comment_count")],
        "removed", "source",
    )
    reason = (
        F.when(~F.coalesce(F.col("video_id"), F.lit("")).rlike(r"^[A-Za-z0-9_-]{11}$"), "invalid_video_id")
        .when(F.col("trending_date").isNull(), "invalid_trending_date")
        .when(F.col("published_at").isNull(), "invalid_publish_time")
        .when(F.col("views").isNull() | (F.col("views") < 0), "invalid_views")
        .when(F.col("removed"), "video_removed")
    )
    checked = typed.withColumn("reason", reason)
    quarantine = checked.filter(F.col("reason").isNotNull())

    # The same video can be listed twice for one day. Keep the later snapshot, which has more views.
    order = Window.partitionBy(*KEY).orderBy(F.desc("views"), F.desc("likes"), F.desc("comment_count"), "title")
    ranked = checked.filter(F.col("reason").isNull()).drop("reason", "removed").withColumn("copy_no", F.row_number().over(order))
    duplicates = ranked.filter("copy_no > 1").drop("copy_no")

    # Some regional category files miss ids that other regions define (29 = Nonprofits & Activism).
    any_region = categories.groupBy("category_id").agg(F.min("category").alias("category_any"))
    silver = (
        ranked.filter("copy_no = 1").drop("copy_no")
        .join(F.broadcast(categories), ["region", "category_id"], "left")
        .join(F.broadcast(any_region), "category_id", "left")
        .withColumn("category", F.coalesce("category", "category_any", F.lit("Unknown"))).drop("category_any")
        .withColumn("trending_month", F.date_format("trending_date", "yyyy-MM"))
    )
    return silver, quarantine, duplicates
