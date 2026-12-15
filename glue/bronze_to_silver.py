"""Glue job 1. Reads every bronze file, writes silver and quarantine, and fails if the quality gate fails."""
import sys
from functools import reduce

import boto3
from awsglue.utils import getResolvedOptions
from pipeline import bronze, quality, silver
from pyspark.sql import DataFrame, SparkSession

args = getResolvedOptions(sys.argv, ["BUCKET", "REGIONS"])
lake, regions = f"s3://{args['BUCKET']}", args["REGIONS"].split(",")
spark = (SparkSession.builder.config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic").getOrCreate())
s3 = boto3.client("s3")


def exists(prefix: str) -> bool:
    return s3.list_objects_v2(Bucket=args["BUCKET"], Prefix=prefix, MaxKeys=1)["KeyCount"] > 0


videos, categories = [], []
for r in regions:
    history = f"bronze/videos/source=kaggle/region={r}/"
    if exists(history):
        videos.append(bronze.read_kaggle(spark, f"{lake}/{history}", r))
    if exists(f"bronze/videos/source=api/region={r}/"):
        videos.append(bronze.read_api(spark, f"{lake}/bronze/videos/source=api/region={r}/*/videos.json", r))
    categories.append(bronze.read_categories(spark, f"{lake}/bronze/categories/region={r}/", r))

union = lambda dfs: reduce(DataFrame.unionByName, dfs)
raw = union(videos).cache()
clean, bad, duplicates = (df.cache() for df in silver.to_silver(raw, union(categories)))
print("rows:", quality.check_silver(raw, clean, bad, duplicates))       # raises before anything is written

clean.write.mode("overwrite").partitionBy("region", "trending_month").parquet(f"{lake}/silver/videos/")
bad.write.mode("overwrite").parquet(f"{lake}/quarantine/videos/")
