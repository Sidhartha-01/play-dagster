"""One fetch run, in plain Python (no Dagster here).

For a feed from the fetch run projection:
  1. POST conex      → open a fetch run
  2. for each location: GET the provider → POST farmgrid (land the payload)
  3. POST conex      → close the fetch run (always, even if something broke)

SERVERS_MODE=stub in .env: the POSTs are only logged (and payloads saved to disk) instead of sent.
"""

import json
import logging
import os
import random
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo

import httpx
from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

log = logging.getLogger(__name__)

PROJECTION_FILE = Path(__file__).parent / "projection.json"
STUB_LANDING_DIR = Path(__file__).resolve().parents[2] / ".dagster_home" / "stub_landing"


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


# ───────────────────────── 4. Our servers (POST only) ─────────────────────────

def post(server_env: str, path: str, body: dict) -> dict:
    """POST to conex or farmgrid; returns the response's `content`.

    Retries 3 times, 1 s apart, on 5xx or no connection. SERVERS_MODE=stub → log + fake reply.
    """
    if os.environ.get("SERVERS_MODE") == "stub":
        log.info(f"[stub] POST {path} {json.dumps(body)[:300]}")
        return _stub_reply(path, body)

    url = os.environ[server_env].rstrip("/") + path
    for attempt in (1, 2, 3):
        try:
            response = httpx.post(url, json=body, timeout=30)
        except httpx.TransportError:
            if attempt == 3:
                raise
        else:
            if response.status_code < 500 or attempt == 3:
                response.raise_for_status()
                return response.json()["content"]
        log.warning(f"POST {path} failed (attempt {attempt}/3), retrying")
        time.sleep(1)
    raise RuntimeError("unreachable")


def open_fetch_run(feed: Feed, run_id: str, trigger: str, start: int, end: int) -> int:
    content = post("CONEX_API_BASE_URL", "/api/0.0.1/feeder/fetch-runs", {
        "feedNumber": feed.feed_number, "trigger": trigger,
        "watermarkStartAt": start, "watermarkEndAt": end,
        "recordsExpected": len(feed.locations), "correlationId": run_id, "attempt": 1,
    })
    return content["fetchRun"]["fetchRunNumber"]


def land_payload(fetch_run_number: int, record_key: str, payload: dict, safe_url: str, date: str) -> dict:
    return post("FARMGRID_API_BASE_URL", "/api/0.0.1/landing-zone/feed-payloads", {
        "fetchRunNumber": fetch_run_number, "sourceRecordKey": record_key,
        "requestParams": {"url": safe_url, "date": date}, "payload": payload,
    })


def close_fetch_run(fetch_run_number: int, failures: list[dict]) -> dict:
    content = post("CONEX_API_BASE_URL", f"/api/0.0.1/feeder/fetch-runs/{fetch_run_number}/close",
                   {"unlandedFailures": failures})
    return content["fetchRun"]            # {state: success | partial | failed, recordsLanded, recordsFailed, …}


# Stub mode: remember what each stub fetch run expects so close can compute its state like conex will
_stub_runs: dict[int, int] = {}


def _stub_reply(path: str, body: dict) -> dict:
    if path.endswith("/close"):
        number = int(path.split("/")[-2])
        expected = _stub_runs.pop(number, 0)
        failed = len(body["unlandedFailures"])
        landed = expected - failed
        state = "success" if failed == 0 and landed > 0 else "partial" if landed > 0 else "failed"
        return {"fetchRun": {"fetchRunNumber": number, "state": state, "recordsLanded": landed, "recordsFailed": failed}}

    if path.endswith("/fetch-runs"):
        number = random.randint(1_000_000_000, 9_999_999_999)
        _stub_runs[number] = body["recordsExpected"]
        return {"fetchRun": {"fetchRunNumber": number, "state": "running"}}

    # feed payload: save it so you can see what would have been landed
    folder = STUB_LANDING_DIR / str(body["fetchRunNumber"])
    folder.mkdir(parents=True, exist_ok=True)
    file_name = body["sourceRecordKey"].split(":")[0].replace(",", "_") + ".json"
    (folder / file_name).write_text(json.dumps(body, indent=2))
    return {"operation": "created", "feedPayload": {"feedPayloadNumber": random.randint(1_000_000_000, 9_999_999_999)}}


# ───────────────────────── 5. The whole fetch run ─────────────────────────

def run_fetch(feed: Feed, run_id: str, trigger: str, logger=log) -> dict:
    """Runs one fetch run for a feed, now. Returns what happened, per location."""
    start, end, date = run_window(feed, datetime.now(UTC))
    fetch_run_number = open_fetch_run(feed, run_id, trigger, start, end)
    logger.info(f"opened fetch run {fetch_run_number} for {feed.feed_slug} ({trigger}, {date})")

    results, failures = [], []
    try:
        for location in feed.locations:
            key = f"{location_key(location)}:{date}"
            try:
                url, safe_url = build_url(feed, location, date)
                payload = call_provider(url, feed.fetch_config.timeout_seconds)
                logger.info(f"raw payload for {key} from {safe_url}:\n{json.dumps(payload, indent=2)}")
                land_payload(fetch_run_number, key, payload, safe_url, date)
                results.append({"location": location_key(location), "status": "landed", "url": safe_url, "error": None})
            except Exception as error:    # one location failing never stops the others
                logger.warning(f"{key}: {error}")
                failures.append({"key": key, "error": str(error)})
                results.append({"location": location_key(location), "status": "failed", "url": None, "error": str(error)})
    finally:
        fetch_run = close_fetch_run(fetch_run_number, failures)

    logger.info(f"closed fetch run {fetch_run_number}: {fetch_run['state']}")
    return {"fetch_run_number": fetch_run_number, "state": fetch_run["state"], "date": date, "locations": results}
