"""Read the two kinds of raw file into one common shape. Bronze files are never edited.

source=kaggle : one CSV per region with months of history (the backfill)
source=api    : one JSON per region per day, exactly as the YouTube Data API returned it
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T

COLUMNS = ["region", "video_id", "trending_date", "title", "channel_title", "category_id", "publish_time",
           "views", "likes", "comment_count", "removed", "source"]

API_SCHEMA = T.StructType([T.StructField("items", T.ArrayType(T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("snippet", T.StructType([T.StructField(c, T.StringType()) for c in ("title", "channelTitle", "categoryId", "publishedAt")])),
    T.StructField("statistics", T.StructType([T.StructField(c, T.StringType()) for c in ("viewCount", "likeCount", "commentCount")])),
])))])

CATEGORY_SCHEMA = T.StructType([T.StructField("items", T.ArrayType(T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("snippet", T.StructType([T.StructField("title", T.StringType())])),
])))])


def read_kaggle(spark: SparkSession, path: str, region: str) -> DataFrame:
    """Everything is read as text. Descriptions contain line breaks and quotes, hence multiLine and escape."""
    raw = spark.read.csv(path, header=True, multiLine=True, escape='"', quote='"')
    return raw.select(
        F.lit(region).alias("region"), "video_id",
        F.expr("try_to_timestamp(trending_date, 'yy.dd.MM')").cast("date").alias("trending_date"),      # 17.14.11 = 14 Nov 2017
        "title", "channel_title", "category_id", "publish_time", "views", "likes", "comment_count",
        (F.lower("video_error_or_removed") == "true").alias("removed"), F.lit("kaggle").alias("source"),
    )


def read_api(spark: SparkSession, path: str, region: str) -> DataFrame:
    """The date comes from the folder name (date=YYYY-MM-DD), which is the day the list was fetched."""
    raw = spark.read.schema(API_SCHEMA).json(path, multiLine=True).withColumn("file", F.input_file_name())
    v = raw.select("file", F.explode("items").alias("v"))
    return v.select(
        F.lit(region).alias("region"), F.col("v.id").alias("video_id"),
        F.to_date(F.regexp_extract("file", r"date=(\d{4}-\d{2}-\d{2})", 1)).alias("trending_date"),
        F.col("v.snippet.title").alias("title"), F.col("v.snippet.channelTitle").alias("channel_title"),
        F.col("v.snippet.categoryId").alias("category_id"), F.col("v.snippet.publishedAt").alias("publish_time"),
        F.col("v.statistics.viewCount").alias("views"), F.col("v.statistics.likeCount").alias("likes"),
        F.col("v.statistics.commentCount").alias("comment_count"),
        F.lit(False).alias("removed"), F.lit("api").alias("source"),
    )


def read_categories(spark: SparkSession, path: str, region: str) -> DataFrame:
    items = spark.read.schema(CATEGORY_SCHEMA).json(path, multiLine=True).select(F.explode("items").alias("c"))
    return items.select(F.lit(region).alias("region"), F.col("c.id").cast("int").alias("category_id"),
                        F.col("c.snippet.title").alias("category")).distinct()
