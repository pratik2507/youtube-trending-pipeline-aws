"""Fetch today's trending list for one region and store it, untouched, in the Bronze layer.

Called once per region by the Step Functions Map state: {"region": "IN", "date": "2026-01-31T01:30:00Z"}
Re-running the same day overwrites the same key, so a retry can never create a second copy.
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request

import boto3

API = "https://www.googleapis.com/youtube/v3"
PAGES = 4               # 4 pages of 50 = the 200 trending slots
s3, ssm = boto3.client("s3"), boto3.client("ssm")


class RetryableError(Exception):
    """Temporary trouble (429 or 5xx). Step Functions retries this one."""


def call(resource: str, **params) -> dict:
    url = f"{API}/{resource}?{urllib.parse.urlencode(params)}"
    try:
        with urllib.request.urlopen(url, timeout=15) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        if e.code == 429 or e.code >= 500:
            raise RetryableError(f"{resource}: HTTP {e.code}") from None
        raise RuntimeError(f"{resource}: HTTP {e.code}") from None     # never log the URL, it holds the key
    except (urllib.error.URLError, TimeoutError) as e:
        raise RetryableError(f"{resource}: {type(e).__name__}") from None


def fetch_videos(region: str, key: str) -> list:
    items, token = [], None
    for _ in range(PAGES):
        page = call("videos", part="snippet,statistics", chart="mostPopular", regionCode=region, maxResults=50, key=key,
                    **({"pageToken": token} if token else {}))
        items += page.get("items", [])
        token = page.get("nextPageToken")
        if not token:
            break
    return items


def handler(event, _context=None):
    region, date = event["region"], event["date"][:10]
    key = ssm.get_parameter(Name=os.environ["API_KEY_PARAMETER"], WithDecryption=True)["Parameter"]["Value"]
    videos = fetch_videos(region, key)
    if not videos:
        raise RetryableError(f"{region}: empty trending list")         # an empty file would look like a good day
    categories = call("videoCategories", part="snippet", regionCode=region, key=key)

    put = lambda path, body: s3.put_object(Bucket=os.environ["BUCKET"], Key=path, ContentType="application/json",
                                           Body=json.dumps(body, ensure_ascii=False).encode())
    put(f"bronze/videos/source=api/region={region}/date={date}/videos.json", {"items": videos})
    put(f"bronze/categories/region={region}/categories.json", categories)
    return {"region": region, "date": date, "videos": len(videos)}
