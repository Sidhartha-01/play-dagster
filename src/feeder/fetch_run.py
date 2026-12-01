"""One fetch run, in plain Python (no Dagster here).

For a feed from the fetch run projection:
  1. conex_api_client     → open a fetch run
  2. for each location: GET the provider → farmgrid_api_client (land the payload)
  3. conex_api_client     → close the fetch run (always, even if something broke)

The two clients are Dagster resources (resources.py), passed in by the asset.
"""

import json
import logging
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

log = logging.getLogger(__name__)

PROJECTION_FILE = Path(__file__).parent / "projection.json"


# ───────────────────────── 1. The projection ─────────────────────────

class _Model(BaseModel):
    """Reads camelCase JSON into snake_case attributes."""
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")


class Provider(_Model):
    slug: str
    name: str = ""


class AuthProfile(_Model):
    auth_type: str = "none"
    auth_params: dict = Field(default_factory=dict)
    secret_ref: str | None = None         # e.g. "env:METEOBLUE_API_KEY" — a reference, never the key


class FetchConfig(_Model):
    schedule_expr: str
    timezone: str = "UTC"
    watermark: dict = Field(default_factory=dict)
    timeout_seconds: int = 600


class Feed(_Model):
    feed_number: int
    feed_slug: str
    feed_name: str = ""
    provider: Provider
    request_params: dict
    auth_profile: AuthProfile | None = None
    fetch_config: FetchConfig
    locations: list[dict]                 # values for the URL placeholders, one entry per location


def load_projection(path: str | None = None) -> list[Feed]:
    """Reads projection.json and returns its feeds."""
    data = json.loads(Path(path or PROJECTION_FILE).read_text())
    if data.get("projectionVersion") != 1:
        raise ValueError(f"unsupported projection version {data.get('projectionVersion')}")
    return [Feed.model_validate(feed) for feed in data["feeds"]]


def location_key(location: dict) -> str:
    """Identifies a location by its coordinates, e.g. "46.86,-97.21"."""
    lat = location.get("latitude", location.get("centerLatitude"))
    lon = location.get("longitude", location.get("centerLongitude"))
    return f"{lat},{lon}"


# ───────────────────────── 2. What "now" means for a feed ─────────────────────────

def run_window(feed: Feed, now: datetime) -> tuple[int, int, str]:
    """(start, end, date) of a run happening now, in the feed's timezone.

    snapshot (Open-Meteo):          this hour
    date_window / query_window:     today, for date_window_days / forecast_days days
    """
    local = now.astimezone(ZoneInfo(feed.fetch_config.timezone))
    watermark = feed.fetch_config.watermark
    if watermark.get("strategy") == "snapshot":
        start = local.replace(minute=0, second=0, microsecond=0)
        end = start + timedelta(hours=1)
    else:
        start = local.replace(hour=0, minute=0, second=0, microsecond=0)
        days = watermark.get("date_window_days") or watermark.get("forecast_days") or 1
        end = start + timedelta(days=int(days))
    return int(start.timestamp()), int(end.timestamp()), start.strftime("%Y-%m-%d")


# ───────────────────────── 3. The provider call ─────────────────────────

def _url_value(values: dict, name: str) -> str:
    """One placeholder value, written like the old JS script did (true/false, 285 not 285.0)."""
    value = values.get(name)
    if value is None or value == "":
        raise ValueError(f"missing {{{name}}} in location")
    if isinstance(value, bool):
        value = "true" if value else "false"
    elif isinstance(value, float) and value.is_integer():
        value = int(value)
    return quote(str(value), safe="-_.!~*'()")


def build_url(feed: Feed, location: dict, date: str) -> tuple[str, str]:
    """Returns (url to call, safe_url without the API key — the only one we store or log)."""
    values = {**location, "date": date}
    filled = re.sub(r"\{(\w+)\}", lambda m: _url_value(values, m.group(1)), feed.request_params["base_url_template"])
    url = httpx.URL(filled)
    for key, value in (feed.request_params.get("query_params") or {}).items():
        url = url.copy_set_param(key, str(value))
    safe_url = str(url)

    auth = feed.auth_profile
    if auth and auth.auth_type == "api_key":
        key = os.environ.get((auth.secret_ref or "").removeprefix("env:"), "")
        if not key:
            raise ValueError(f"{auth.secret_ref} is not set in .env")
        url = url.copy_set_param(auth.auth_params["name"], key)
    return str(url), safe_url


def call_provider(url: str, timeout: int) -> dict:
    """One GET, never retried. Any error fails only this location."""
    response = httpx.get(url, timeout=timeout)
    response.raise_for_status()
    data = response.json()
    if not data:
        raise ValueError("provider returned an empty response")
    return data if isinstance(data, dict) else {"items": data}


# ───────────────────────── 4. The whole fetch run ─────────────────────────

def run_fetch(feed: Feed, run_id: str, trigger: str, conex_api_client, farmgrid_api_client, logger=log) -> dict:
    """Runs one fetch run for a feed, now. Returns what happened, per location."""
    start, end, date = run_window(feed, datetime.now(UTC))
    fetch_run_number = conex_api_client.open_fetch_run(feed, run_id, trigger, start, end)
    logger.info(f"opened fetch run {fetch_run_number} for {feed.feed_slug} ({trigger}, {date})")

    results, failures = [], []
    try:
        for location in feed.locations:
            key = f"{location_key(location)}:{date}"
            try:
                url, safe_url = build_url(feed, location, date)
                payload = call_provider(url, feed.fetch_config.timeout_seconds)
                logger.info(f"raw payload for {key} from {safe_url}:\n{json.dumps(payload, indent=2)}")
                farmgrid_api_client.land_payload(fetch_run_number, key, payload, safe_url, date)
                results.append({"location": location_key(location), "status": "landed", "url": safe_url, "error": None})
            except Exception as error:    # one location failing never stops the others
                logger.warning(f"{key}: {error}")
                failures.append({"key": key, "error": str(error)})
                results.append({"location": location_key(location), "status": "failed", "url": None, "error": str(error)})
    finally:
        fetch_run = conex_api_client.close_fetch_run(fetch_run_number, failures)

    logger.info(f"closed fetch run {fetch_run_number}: {fetch_run['state']}")
    return {"fetch_run_number": fetch_run_number, "state": fetch_run["state"], "date": date, "locations": results}
