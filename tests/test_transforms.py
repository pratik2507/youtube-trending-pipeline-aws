import json
from pathlib import Path

import pytest
from pyspark.sql import Row

from pipeline import bronze, gold, quality, silver

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="module")
def layers(spark):
    raw = bronze.read_kaggle(spark, str(FIX / "INvideos.csv"), "IN")
    cats = bronze.read_categories(spark, str(FIX / "IN_category_id.json"), "IN").unionByName(
        bronze.read_categories(spark, str(FIX / "US_category_id.json"), "US"))
    return raw, *silver.to_silver(raw, cats)


def test_every_bronze_row_is_accounted_for(layers):
    assert sum(df.count() for df in layers[1:]) == layers[0].count() == 13


def test_bad_rows_are_quarantined_with_a_reason(layers):
    reasons = {r["reason"]: r["count"] for r in layers[2].groupBy("reason").count().collect()}
    assert reasons == {"invalid_video_id": 2, "video_removed": 1}       # '#NAME?' comes from Excel mangling an id


def test_duplicates_keep_the_later_snapshot(layers):
    kept = {(r.video_id, r.trending_date): r.views for r in layers[1].collect()}
    assert layers[3].count() == 2
    assert all(kept[(d.video_id, d.trending_date)] >= d.views for d in layers[3].collect())


def test_types_dates_and_category_fallback(layers):
    rows = layers[1].collect()
    assert all(r.trending_date.year in (2017, 2018) and isinstance(r.views, int) for r in rows)
    assert {r.category for r in rows if r.category_id == 29} == {"Nonprofits & Activism"}     # not in the Indian file


def test_gold_adds_up_to_silver(layers):
    life = gold.video_lifetime(layers[1])
    quality.check_gold(layers[1], gold.category_by_month(layers[1]), life)
    assert life.filter("days_to_trend < 0").count() == 0


def test_gate_stops_a_bad_day(spark, layers):
    raw, good, bad, dupes = layers
    with pytest.raises(quality.QualityError, match="missing or multiplied"):
        quality.check_silver(raw, good.limit(3), bad, dupes)
    with pytest.raises(quality.QualityError, match="quarantined"):
        quality.check_silver(raw, good, bad, dupes)                     # 3 of 13 rows is far above the 5% limit


def test_api_files_take_the_same_shape(spark, tmp_path):
    day = tmp_path / "region=IN" / "date=2026-01-31"
    day.mkdir(parents=True)
    item = {"id": "abcdefghijk", "snippet": {"title": "T", "channelTitle": "C", "categoryId": "10", "publishedAt": "2026-01-30T10:00:00Z"},
            "statistics": {"viewCount": "1000", "likeCount": "50"}}     # comments can be switched off
    (day / "videos.json").write_text(json.dumps({"items": [item]}))
    raw = bronze.read_api(spark, f"{tmp_path}/region=IN/*/videos.json", "IN")
    assert raw.columns == bronze.COLUMNS
    cats = spark.createDataFrame([Row(region="IN", category_id=10, category="Music")])
    row = silver.to_silver(raw, cats)[0].first()
    assert (str(row.trending_date), row.views, row.comment_count, row.category) == ("2026-01-31", 1000, None, "Music")
