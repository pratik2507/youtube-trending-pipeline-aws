"""Glue job 2. Builds the gold tables from silver."""
import sys

from awsglue.utils import getResolvedOptions
from pipeline import gold, quality
from pyspark.sql import SparkSession

args = getResolvedOptions(sys.argv, ["BUCKET"])
lake = f"s3://{args['BUCKET']}"
spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()

silver = spark.read.parquet(f"{lake}/silver/videos/").cache()
lifetime = gold.video_lifetime(silver).cache()
by_month = gold.category_by_month(silver)
quality.check_gold(silver, by_month, lifetime)

tables = {"category_by_month": by_month, "video_lifetime": lifetime,
          "region_summary": gold.region_summary(silver, lifetime), "channel_leaderboard": gold.channel_leaderboard(lifetime)}
for name, df in tables.items():
    df.write.mode("overwrite").partitionBy("region").parquet(f"{lake}/gold/{name}/")
