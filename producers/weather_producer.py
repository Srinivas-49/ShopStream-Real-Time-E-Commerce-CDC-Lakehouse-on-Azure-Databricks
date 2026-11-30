import logging
import os
import time
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from kafka_common import build_producer, delivery_report, to_json

log = logging.getLogger("weather")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "60"))
URL = "https://api.open-meteo.com/v1/forecast"
CITIES = {
    "Seattle": (47.61, -122.33), "Austin": (30.27, -97.74), "London": (51.51, -0.13),
    "Berlin": (52.52, 13.41), "Bengaluru": (12.97, 77.59), "Hyderabad": (17.39, 78.49),
    "Toronto": (43.65, -79.38), "Sydney": (-33.87, 151.21),
}


def http_session() -> requests.Session:
    retry = Retry(
        total=5,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        respect_retry_after_header=True,
        allowed_methods=["GET"],
    )
    s = requests.Session()
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s


def main():
    producer = build_producer("weather-producer")
    cb = delivery_report(log)
    session = http_session()
    while True:
        for city, (lat, lon) in CITIES.items():
            try:
                resp = session.get(URL, timeout=10, params={
                    "latitude": lat, "longitude": lon,
                    "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
                })
                resp.raise_for_status()
                cur = resp.json()["current"]
                msg = {
                    "city": city,
                    "observed_at": cur["time"],
                    "temperature_c": cur["temperature_2m"],
                    "humidity_pct": cur["relative_humidity_2m"],
                    "precip_mm": cur["precipitation"],
                    "wind_kmh": cur["wind_speed_10m"],
                    "ingested_at": datetime.now(timezone.utc).isoformat(),
                }
                producer.produce("weather", key=city, value=to_json(msg), on_delivery=cb)
            except Exception as exc:
                log.error("weather fetch failed city=%s err=%s", city, exc)
        producer.flush(10)
        log.info("weather batch published for %s cities", len(CITIES))
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
