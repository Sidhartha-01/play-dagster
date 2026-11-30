"""Builds the provider request for one field: URL template, query params, auth, secret lookup."""

import base64
import json
import os
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import quote

import httpx

from farmgrid_feeder.errors import ProviderError
from farmgrid_feeder.models import BuiltRequest, FeedProjection, FieldIdentity

PLACEHOLDER = re.compile(r"\{([A-Za-z0-9_]+)\}")
# Placeholders filled at run time, not from the field
RUNTIME_PLACEHOLDERS = frozenset({"date"})
# Auth types that need secret material from secret_ref
SECRET_AUTH_TYPES = frozenset({"api_key", "basic"})
# Auth types a provider call can use (jwt_bearer is a user's session token, for manual_input feeds only)
PROVIDER_AUTH_TYPES = frozenset({"none", "api_key", "basic"})


# input: secret_ref, env; output: the secret (env:NAME or appsetting://<app>/NAME → $NAME), or None
def resolve_secret(secret_ref: str | None, env: Mapping[str, str] | None = None) -> str | None:
    env = os.environ if env is None else env
    if not secret_ref:
        return None
    if secret_ref.startswith("env:"):
        name = secret_ref[len("env:"):]
    elif secret_ref.startswith("appsetting://"):
        name = secret_ref.rsplit("/", 1)[-1]
    else:
        return None
    return env.get(name) or None


# input: auth_type, auth_params; output: problems with the params (empty = valid)
def check_auth_params(auth_type: str, params: dict[str, Any]) -> list[str]:
    if auth_type == "none":
        return []
    if auth_type == "api_key":
        issues = []
        if params.get("in") not in ("query", "header"):
            issues.append(f'auth_params.in must be "query" or "header" for api_key (got {json.dumps(params.get("in"))})')
        if not params.get("name"):
            issues.append("auth_params.name is required for api_key")
        return issues
    if auth_type == "basic":
        return [] if params.get("username") else ["auth_params.username is required for basic"]
    if auth_type == "jwt_bearer":
        return [] if params.get("issuer") else ["auth_params.issuer is required for jwt_bearer"]
    return [f'auth_type "{auth_type}" is not supported']


# input: template; output: placeholder names, in order
def extract_placeholders(template: str) -> list[str]:
    return PLACEHOLDER.findall(template)


# input: value; output: string as the JS script rendered it (true/false, 285 not 285.0)
def format_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


# input: feed, field, runtime values ({"date": ...}), secret; output: BuiltRequest (redacted_url has no secret).
# Raises ProviderError when the field is missing a placeholder value.
def build_request(feed: FeedProjection, field: FieldIdentity, runtime: dict[str, str], secret: str | None) -> BuiltRequest:
    def fill(match: re.Match) -> str:
        name = match.group(1)
        value = runtime[name] if name in runtime else field.value(name)
        if value is None or value == "":
            raise ProviderError(f"no value for placeholder {{{name}}} for field {field.field_id}")
        return quote(format_value(value), safe="-_.!~*'()")

    url = httpx.URL(PLACEHOLDER.sub(fill, str(feed.request_params.get("base_url_template", ""))))
    for key, value in (feed.request_params.get("query_params") or {}).items():
        url = url.copy_set_param(str(key), format_value(value))
    redacted_url = str(url)

    headers = {"Accept": "application/json"}
    auth = feed.auth_profile
    if auth and auth.auth_type == "api_key":
        value = f"{auth.auth_params.get('prefix') or ''}{secret or ''}"
        if auth.auth_params.get("in") == "header":
            headers[str(auth.auth_params["name"])] = value
        else:
            url = url.copy_set_param(str(auth.auth_params["name"]), value)
    elif auth and auth.auth_type == "basic":
        token = base64.b64encode(f"{auth.auth_params['username']}:{secret or ''}".encode()).decode()
        headers["Authorization"] = f"Basic {token}"
    return BuiltRequest(url=str(url), headers=headers, redacted_url=redacted_url)
