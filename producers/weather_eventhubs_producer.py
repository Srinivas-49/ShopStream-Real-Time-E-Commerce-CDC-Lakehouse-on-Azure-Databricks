import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import requests
from azure.eventhub import EventData, EventHubProducerClient
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("weather-eventhubs")

CONNECTION_STRING = os.environ.get("EH_CONNECTION_STRING")
EH_NAMESPACE = os.environ.get("EH_NAMESPACE")
EVENT_HUB = os.environ.get("EH_WEATHER_HUB", "weather")
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "60"))
CITIES = {
    "Seattle": (47.61, -122.33), "Austin": (30.27, -97.74), "London": (51.51, -0.13),
    "Berlin": (52.52, 13.41), "Bengaluru": (12.97, 77.59), "Hyderabad": (17.39, 78.49),
    "Toronto": (43.65, -79.38), "Sydney": (-33.87, 151.21),
}

http = requests.Session()
http.mount("https://", HTTPAdapter(max_retries=Retry(
    total=5, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])))

if CONNECTION_STRING:
    producer = EventHubProducerClient.from_connection_string(
        CONNECTION_STRING, eventhub_name=EVENT_HUB, retry_total=5)
else:
    from azure.identity import DefaultAzureCredential
    producer = EventHubProducerClient(f"{EH_NAMESPACE}.servicebus.windows.net", EVENT_HUB,
                                      credential=DefaultAzureCredential(), retry_total=5)

with producer:
    while True:
        sent = 0
        for city, (lat, lon) in CITIES.items():
            try:
                cur = http.get("https://api.open-meteo.com/v1/forecast", timeout=10, params={
                    "latitude": lat, "longitude": lon,
                    "current": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
                }).json()["current"]
                body = {
                    "city": city, "observed_at": cur["time"],
                    "temperature_c": cur["temperature_2m"], "humidity_pct": cur["relative_humidity_2m"],
                    "precip_mm": cur["precipitation"], "wind_kmh": cur["wind_speed_10m"],
                    "ingested_at": datetime.now(timezone.utc).isoformat(),
                }
                batch = producer.create_batch(partition_key=city)
                event = EventData(json.dumps(body))
                event.properties = {"source": "open-meteo", "schema_version": "1"}
                batch.add(event)
                producer.send_batch(batch)
                sent += 1
            except Exception as exc:
                log.error("failed city=%s err=%s", city, exc)
        log.info("sent %s weather events to event hub '%s'", sent, EVENT_HUB)
        time.sleep(POLL_SECONDS)
