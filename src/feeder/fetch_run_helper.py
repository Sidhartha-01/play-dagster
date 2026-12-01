"""Helpers for a fetch run (no Dagster here): read the projection, work out the run window,
build the provider URL and call the provider. Used by fetch_run.py."""

import json
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

PROJECTION_FILE = Path(__file__).parent / "projection.json"
LOCATIONS_FILE = Path(__file__).parent / "locations.json"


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


class Dataset(_Model):
    slug: str                             # e.g. "current-weather-conditions"


class Feed(_Model):
    feed_number: int
    feed_slug: str
    feed_name: str = ""
    provider: Provider
    dataset: Dataset
    request_params: dict
    auth_profile: AuthProfile | None = None
    fetch_config: FetchConfig

    @property
    def dataset_name(self) -> str:
        """<provider slug>.<dataset slug>, e.g. "open-meteo.current-weather-conditions": the name used everywhere."""
        return f"{self.provider.slug}.{self.dataset.slug}"


def load_projection(path: str | None = None) -> list[Feed]:
    """Reads projection.json and returns its feeds."""
    data = json.loads(Path(path or PROJECTION_FILE).read_text())
    if data.get("projectionVersion") != 1:
        raise ValueError(f"unsupported projection version {data.get('projectionVersion')}")
    return [Feed.model_validate(feed) for feed in data["feeds"]]


# ───────────────────────── 1b. The locations (kept out of the projection) ─────────────────────────

def load_locations(path: str | None = None) -> list[dict]:
    """Reads locations.json: where to fetch for, shared by every feed.

    Kept out of the projection so a location change doesn't need a new projection version.
    Each location has every value any feed's URL template needs; a feed uses only its own placeholders.
    Read at the start of every fetch run, so an edit applies on the next run (no reload).
    Stand-in until farmgrid serves its fields' locations.
    """
    return json.loads(Path(path or LOCATIONS_FILE).read_text())["locations"]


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
