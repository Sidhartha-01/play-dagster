"""farmgrid-api-server: land one feed payload (POST). Farmgrid writes the conex fetch record and the payload row."""

from typing import Any

import httpx

from farmgrid_feeder.errors import LandingError
from farmgrid_feeder.gateways.http_client import HttpClient
from farmgrid_feeder.models import FeedPayloadLandResult


class FarmgridGateway:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    # input: open fetch run number, record key, field id, payload, redacted request context;
    # output: land result (operation created | existing). Retries 5xx / transport; 4xx is final.
    def land_feed_payload(self, *, fetch_run_number: int, source_record_key: str, field_id: str | None,
                          payload: dict[str, Any], request_params: dict[str, Any]) -> FeedPayloadLandResult:
        body = {"fetchRunNumber": fetch_run_number, "sourceRecordKey": source_record_key, "fieldId": field_id,
                "observedAt": None, "requestParams": request_params, "payload": payload}
        try:
            response = self._http.post("landFeedPayload", body)
        except httpx.TransportError as error:
            raise LandingError(f"farmgrid: no response ({type(error).__name__})") from error
        if response.status >= 400:
            raise LandingError(f"farmgrid could not land the payload (HTTP {response.status}): {response.message}")
        content = response.content
        return FeedPayloadLandResult.model_validate({**(content.get("feedPayload") or {}), "operation": content.get("operation")})
