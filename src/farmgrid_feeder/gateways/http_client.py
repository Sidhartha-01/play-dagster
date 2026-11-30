"""POST-only JSON client for our servers, with retries on transport errors and 408/429/5xx."""

import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx

from farmgrid_feeder.config import ApiServerConfig

log = logging.getLogger(__name__)

RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


@dataclass
class HttpResponse:
    status: int
    body: Any

    # input: none; output: the server's {content} object ({} when absent)
    @property
    def content(self) -> dict:
        if not isinstance(self.body, dict):
            return {}
        return self.body.get("content") or {}

    # input: none; output: the server's {message}, for error text
    @property
    def message(self) -> str:
        return str(self.body.get("message", "")) if isinstance(self.body, dict) else ""


class HttpClient:
    # input: server config (base URL, timeout, attempts, backoff), TLS verify
    def __init__(self, server: ApiServerConfig, verify: str | bool = True) -> None:
        if not server.base_url:
            raise ValueError("missing server base URL (set CONEX_API_BASE_URL / FARMGRID_API_BASE_URL in .env)")
        self._server = server
        self._client = httpx.Client(base_url=server.base_url.rstrip("/"), timeout=server.timeout_ms / 1000, verify=verify)

    # input: endpoint key, JSON body, path params; output: HttpResponse (any status).
    # Raises httpx.TransportError when no response came back after all attempts.
    def post(self, endpoint: str, body: dict, path_params: dict[str, Any] | None = None) -> HttpResponse:
        path = self._server.endpoints[endpoint]
        for name, value in (path_params or {}).items():
            path = path.replace(f":{name}", str(value))

        attempts = max(1, self._server.max_attempts)
        for attempt in range(1, attempts + 1):
            try:
                response = self._client.post(path, json=body, headers={"Accept": "application/json"})
            except httpx.TransportError:
                if attempt == attempts:
                    raise
                log.warning("POST %s failed to connect (attempt %s/%s), retrying", path, attempt, attempts)
            else:
                if response.status_code not in RETRYABLE_STATUSES or attempt == attempts:
                    return HttpResponse(response.status_code, _json_or_none(response))
                log.warning("POST %s returned HTTP %s (attempt %s/%s), retrying", path, response.status_code, attempt, attempts)
            time.sleep(self._server.backoff_ms / 1000)
        raise AssertionError("unreachable")


def _json_or_none(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None
