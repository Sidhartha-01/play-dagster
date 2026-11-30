"""conex-api-server: open and close fetch runs (POST only)."""

import httpx

from farmgrid_feeder.errors import ConexError, FetchRunConfigError
from farmgrid_feeder.gateways.http_client import HttpClient, HttpResponse
from farmgrid_feeder.models import FetchRun, FetchRunWindow, UnlandedFailure


class ConexGateway:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    # input: feed number, trigger, window, expected record count, correlation id (Dagster run id), attempt,
    #        parent correlation id; output: the open fetch run (conex returns the existing one on a repeat call)
    def open_fetch_run(self, *, feed_number: int, trigger: str, window: FetchRunWindow, records_expected: int,
                       correlation_id: str, attempt: int, parent_correlation_id: str | None = None) -> FetchRun:
        body = {"feedNumber": feed_number, "trigger": trigger, "watermarkStartAt": window.start,
                "watermarkEndAt": window.end, "recordsExpected": records_expected, "correlationId": correlation_id,
                "attempt": attempt, "parentCorrelationId": parent_correlation_id}
        response = self._post("openFetchRun", body)
        return FetchRun.model_validate(response.content.get("fetchRun"))

    # input: fetch run number, fields that never reached landing; output: the closed fetch run (conex computes the state)
    def close_fetch_run(self, fetch_run_number: int, unlanded_failures: list[UnlandedFailure]) -> FetchRun:
        body = {"unlandedFailures": [f.to_wire() for f in unlanded_failures]}
        response = self._post("closeFetchRun", body, {"fetchRunNumber": fetch_run_number})
        return FetchRun.model_validate(response.content.get("fetchRun"))

    def _post(self, endpoint: str, body: dict, path_params: dict | None = None) -> HttpResponse:
        try:
            response = self._http.post(endpoint, body, path_params)
        except httpx.TransportError as error:
            raise ConexError(f"conex {endpoint}: no response ({type(error).__name__})") from error
        if response.status == 409:
            # FEED_NOT_ACTIVE / FETCH_CONFIG_NOT_UNIQUE: the feed itself needs fixing in conex
            raise FetchRunConfigError(f"conex {endpoint} rejected the feed (HTTP 409): {response.message}")
        if response.status >= 400:
            raise ConexError(f"conex {endpoint} failed (HTTP {response.status}): {response.message}")
        return response
