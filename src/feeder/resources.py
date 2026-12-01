"""Dagster resources for our two servers: ConexApiClient and FarmgridApiClient.

Same pattern as farmgrid-api-server's ConexApiClient (src/lib/conexApiClient.ts):
endpoint URLs are never hardcoded. Each method names an endpoint key, and
send_configured_request() looks it up in configs/<env>/serviceConfigs/service.yml.
"""

import json
import logging
import os
import random
import time
from pathlib import Path
from urllib.parse import quote

import dagster as dg
import httpx
import yaml

log = logging.getLogger(__name__)

# Status codes worth retrying. Any other 4xx is deterministic, so retrying just wastes the budget.
RETRYABLE_STATUS_CODES = {408, 429, 502, 503, 504}

STUB_LANDING_DIR = Path(__file__).resolve().parents[2] / ".dagster_home" / "stub_landing"


class _ApiClient(dg.ConfigurableResource):
    """Sends requests to the endpoints of one service.yml section (conexApiServer / farmgridApiServer)."""

    base_url: str
    mode: str = "stub"          # stub | real
    defaults: dict              # timeoutMs, maxAttempts, backoffMs, retryable
    endpoints_config: dict      # endpointKey → {path, method, version}

    def send_configured_request(self, endpoint_key: str, body: dict, path_params: dict | None = None) -> dict:
        """Builds the URL from the endpoint's config, sends it (with retries), returns the response's `content`."""
        endpoint = self.endpoints_config.get(endpoint_key)
        if not endpoint:
            raise ValueError(f"endpoint {endpoint_key!r} is not configured for {type(self).__name__} in service.yml")

        # {version} from the config, then :param tokens from the caller
        path = endpoint["path"].replace("{version}", endpoint["version"])
        for key, value in (path_params or {}).items():
            path = path.replace(":" + key, quote(str(value)))

        if self.mode == "stub":
            log.info(f"[stub] {endpoint['method']} {path} {json.dumps(body)[:300]}")
            return _stub_reply(endpoint_key, body, path_params or {})

        attempts = self.defaults["maxAttempts"] if self.defaults["retryable"] else 1
        for attempt in range(1, attempts + 1):
            started = time.monotonic()
            error, response = None, None
            try:
                response = httpx.request(endpoint["method"], self.base_url.rstrip("/") + path, json=body,
                                         timeout=self.defaults["timeoutMs"] / 1000)
            except httpx.TransportError as transport_error:     # no connection / timeout: no HTTP response at all
                error = transport_error

            status = response.status_code if response is not None else None
            duration_ms = round((time.monotonic() - started) * 1000)
            log.info(f"{type(self).__name__} request completed: {endpoint_key} status={status} "
                     f"durationMs={duration_ms} attempt={attempt}/{attempts}")

            retry = error is not None or status in RETRYABLE_STATUS_CODES
            if not retry or attempt == attempts:
                break
            # exponential backoff with jitter, so concurrent callers don't retry in lockstep
            time.sleep(self.defaults["backoffMs"] / 1000 * 2 ** (attempt - 1) * (0.5 + random.random()))

        if error is not None:
            raise error
        response.raise_for_status()                             # status >= 400 → error
        return response.json()["content"]


class ConexApiClient(_ApiClient):
    """conex-api-server: opens and closes fetch runs."""

    def open_fetch_run(self, feed, run_id: str, trigger: str, start: int, end: int, records_expected: int) -> int:
        content = self.send_configured_request("openFetchRun", {
            "feedNumber": feed.feed_number, "trigger": trigger,
            "watermarkStartAt": start, "watermarkEndAt": end,
            "recordsExpected": records_expected, "correlationId": run_id, "attempt": 1,
        })
        return content["fetchRun"]["fetchRunNumber"]

    def close_fetch_run(self, fetch_run_number: int, failures: list[dict]) -> dict:
        content = self.send_configured_request("closeFetchRun", {"unlandedFailures": failures},
                                               path_params={"fetchRunNumber": fetch_run_number})
        return content["fetchRun"]      # {state: success | partial | failed, recordsLanded, recordsFailed, …}


class FarmgridApiClient(_ApiClient):
    """farmgrid-api-server: lands one payload into landing_zone.feed_payloads."""

    def land_payload(self, fetch_run_number: int, record_key: str, payload: dict, safe_url: str, date: str) -> dict:
        return self.send_configured_request("landFeedPayload", {
            "fetchRunNumber": fetch_run_number, "sourceRecordKey": record_key,
            "requestParams": {"url": safe_url, "date": date}, "payload": payload,
        })


# ───────────── Building the clients from service.yml ─────────────

def load_service_config() -> dict:
    """configs/<ENVIRONMENT>/serviceConfigs/service.yml, with ${VAR} filled in from .env."""
    environment = os.environ["ENVIRONMENT"]         # development | staging | production
    path = Path(__file__).parent / "configs" / environment / "serviceConfigs" / "service.yml"
    return yaml.safe_load(os.path.expandvars(path.read_text()))


def _api_client(cls: type, section: dict):
    """A client resource from one service.yml section."""
    return cls(base_url=section["baseUrl"], mode=section["mode"],
               defaults=section["defaults"], endpoints_config=section["endpointsConfig"])


def api_clients() -> dict:
    """The two client resources, built from service.yml. Keys = the asset's parameter names."""
    service_config = load_service_config()
    return {
        "conex_api_client": _api_client(ConexApiClient, service_config["conexApiServer"]),
        "farmgrid_api_client": _api_client(FarmgridApiClient, service_config["farmgridApiServer"]),
    }


# ───────────── Stub mode: fake replies, shaped like the real servers' `content` ─────────────

# what each stub fetch run expects, so close can compute its state like conex will
_stub_runs: dict[int, int] = {}


def _stub_reply(endpoint_key: str, body: dict, path_params: dict) -> dict:
    if endpoint_key == "openFetchRun":
        number = random.randint(1_000_000_000, 9_999_999_999)
        _stub_runs[number] = body["recordsExpected"]
        return {"fetchRun": {"fetchRunNumber": number, "state": "running"}}

    if endpoint_key == "closeFetchRun":
        number = int(path_params["fetchRunNumber"])
        expected = _stub_runs.pop(number, 0)
        failed = len(body["unlandedFailures"])
        landed = expected - failed
        state = "success" if failed == 0 and landed > 0 else "partial" if landed > 0 else "failed"
        return {"fetchRun": {"fetchRunNumber": number, "state": state, "recordsLanded": landed, "recordsFailed": failed}}

    if endpoint_key == "landFeedPayload":
        # save it so you can see what would have been landed
        folder = STUB_LANDING_DIR / str(body["fetchRunNumber"])
        folder.mkdir(parents=True, exist_ok=True)
        file_name = body["sourceRecordKey"].split(":")[0].replace(",", "_") + ".json"
        (folder / file_name).write_text(json.dumps(body, indent=2))
        return {"operation": "created", "feedPayload": {"feedPayloadNumber": random.randint(1_000_000_000, 9_999_999_999)}}

    raise ValueError(f"no stub reply for endpoint {endpoint_key!r}")
