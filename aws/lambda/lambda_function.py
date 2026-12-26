import json
import os
import urllib.request
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")
BUCKET = os.environ.get("BUCKET_NAME", "weather-pipeline-30")

CITIES = {
    "chennai": (13.08, 80.27),
    "mumbai": (19.07, 72.88),
    "delhi": (28.61, 77.21),
    "bengaluru": (12.97, 77.59),
    "kolkata": (22.57, 88.36),
}

API_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude={lat}&longitude={lon}"
    "&hourly=temperature_2m,precipitation,relative_humidity_2m,wind_speed_10m"
)


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    saved = []

    for city, (lat, lon) in CITIES.items():
        url = API_URL.format(lat=lat, lon=lon)
        with urllib.request.urlopen(url, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))

        data["city"] = city
        data["ingested_at"] = now.isoformat()

        key = f"raw/{city}/{now:%Y-%m-%d}/{city}_{stamp}.json"
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=json.dumps(data),
            ContentType="application/json",
        )
        saved.append(key)

    return {"statusCode": 200, "saved": saved}