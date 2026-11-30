"""Data providers (open-meteo, USNO, MeteoBlue): one GET per field, never retried."""

from typing import Any

import httpx

from farmgrid_feeder.errors import ProviderError
from farmgrid_feeder.models import BuiltRequest


class ProviderGateway:
    def __init__(self, user_agent: str) -> None:
        self._user_agent = user_agent

    # input: built request, timeout seconds; output: parsed JSON. Error messages never include the secret URL.
    def get(self, request: BuiltRequest, timeout_seconds: int) -> Any:
        try:
            response = httpx.get(request.url, headers={"User-Agent": self._user_agent, **request.headers},
                                 timeout=timeout_seconds)
        except httpx.TimeoutException as error:
            raise ProviderError(f"provider call timed out after {timeout_seconds}s") from error
        except httpx.TransportError as error:
            raise ProviderError(f"provider unreachable ({type(error).__name__})") from error
        if response.status_code in (401, 403):
            raise ProviderError(f"auth rejected by provider (HTTP {response.status_code})")
        if not response.is_success:
            raise ProviderError(f"provider returned HTTP {response.status_code}")
        try:
            return response.json()
        except ValueError as error:
            raise ProviderError("provider returned invalid JSON") from error
