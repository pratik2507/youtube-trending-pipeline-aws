"""Run the whole pipeline on a laptop, without AWS.

    python scripts/run_local.py --raw data/kaggle --out lake --regions IN US GB CA

The same functions run inside the Glue jobs; only the paths differ.
"""
import argparse
import sys
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pipeline import bronze, gold, quality, silver  # noqa: E402


def session() -> SparkSession:
    spark = (SparkSession.builder.master("local[2]").appName("youtube-trending")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "8").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/kaggle"); ap.add_argument("--out", default="lake")
    ap.add_argument("--regions", nargs="+", default=["IN", "US", "GB", "CA"]); ap.add_argument("--export", help="also write gold tables as CSV here")
    a = ap.parse_args()
    spark, union = session(), lambda dfs: reduce(DataFrame.unionByName, dfs)

    raw = union([bronze.read_kaggle(spark, f"{a.raw}/{r}videos.csv", r) for r in a.regions]).cache()
    categories = union([bronze.read_categories(spark, f"{a.raw}/{r}_category_id.json", r) for r in a.regions]).cache()
    clean, bad, dupes = (df.cache() for df in silver.to_silver(raw, categories))
    print("rows:", quality.check_silver(raw, clean, bad, dupes))
    bad.groupBy("region", "reason").count().orderBy("region", "reason").show()
    clean.write.mode("overwrite").partitionBy("region", "trending_month").parquet(f"{a.out}/silver/videos")
    bad.write.mode("overwrite").parquet(f"{a.out}/quarantine/videos")

    lifetime = gold.video_lifetime(clean).cache()
    tables = {"category_by_month": gold.category_by_month(clean), "region_summary": gold.region_summary(clean, lifetime),
              "channel_leaderboard": gold.channel_leaderboard(lifetime)}
    quality.check_gold(clean, tables["category_by_month"], lifetime)
    lifetime.write.mode("overwrite").partitionBy("region").parquet(f"{a.out}/gold/video_lifetime")
    for name, df in tables.items():
        df.write.mode("overwrite").partitionBy("region").parquet(f"{a.out}/gold/{name}")
        if a.export:
            df.toPandas().to_csv(Path(a.export) / f"{name}.csv", index=False)
    tables["region_summary"].show(truncate=False)
    tables["channel_leaderboard"].filter("rank <= 3").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
