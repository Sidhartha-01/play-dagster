"""Config check for one feed (ported from runFeeds.ts checkFeedConfig). fail = no fetch run is opened; warn = runs."""

from collections.abc import Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from farmgrid_feeder.models import LANDING_TABLE, ConfigCheckResult, FeedProjection
from farmgrid_feeder.services.request_builder import (
    PROVIDER_AUTH_TYPES,
    RUNTIME_PLACEHOLDERS,
    SECRET_AUTH_TYPES,
    check_auth_params,
    extract_placeholders,
    resolve_secret,
)
from farmgrid_feeder.services.watermark import STRATEGIES

_CRON_RANGES = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]


# input: 5-field cron expression; output: void, or ValueError
def validate_cron(expr: str) -> None:
    fields = expr.split()
    if len(fields) != 5:
        raise ValueError(f"cron expression must have 5 fields, got {len(fields)}")
    for field, (low, high) in zip(fields, _CRON_RANGES):
        for part in field.split(","):
            value, _, step = part.partition("/")
            if step and (not step.isdigit() or int(step) < 1):
                raise ValueError(f'invalid step "{part}"')
            if value == "*":
                continue
            bounds = value.split("-") if "-" in value else [value, value]
            if len(bounds) != 2 or not all(b.isdigit() for b in bounds):
                raise ValueError(f'invalid value "{part}"')
            if int(bounds[0]) < low or int(bounds[1]) > high or int(bounds[0]) > int(bounds[1]):
                raise ValueError(f'value out of range in "{part}" (allowed {low}-{high})')


# input: timezone name; output: True for a valid IANA zone
def is_valid_timezone(tz: str) -> bool:
    try:
        ZoneInfo(tz)
        return True
    except (ZoneInfoNotFoundError, ValueError):
        return False


# input: feed, env (for secrets); output: pass / warn / fail with issues
def check_feed(feed: FeedProjection, env: Mapping[str, str] | None = None) -> ConfigCheckResult:
    issues: list[str] = []
    warnings: list[str] = []
    fc = feed.fetch_config

    if feed.status != "active":
        issues.append(f'feed status is "{feed.status}"')
    if feed.fetch_method != "api_pull":
        issues.append(f'fetch_method "{feed.fetch_method}" is not api_pull')

    # Schedule
    if fc.schedule_kind == "cron":
        try:
            validate_cron(fc.schedule_expr or "")
        except ValueError as error:
            issues.append(f'schedule_expr "{fc.schedule_expr}" is invalid: {error}')
    elif fc.schedule_expr:
        warnings.append(f'schedule_expr is set but schedule_kind is "{fc.schedule_kind}" (it will be ignored)')
    if not is_valid_timezone(fc.timezone):
        issues.append(f'timezone "{fc.timezone}" is not a valid IANA timezone')

    # Dataset: I2 (method validity), I3 (auth requirement)
    if feed.dataset is None:
        issues.append("source dataset not found")
    else:
        if feed.fetch_method not in feed.dataset.delivery_methods:
            issues.append(f'I2: fetch_method "{feed.fetch_method}" is not in the dataset\'s delivery_methods '
                          f'[{", ".join(feed.dataset.delivery_methods)}]')
        if "none" not in feed.dataset.supported_auth and feed.auth_profile is None:
            issues.append("I3: dataset requires auth but the feed has no auth profile")

    # Auth profile
    auth = feed.auth_profile
    if auth:
        if auth.status != "active":
            issues.append(f'auth profile status is "{auth.status}"')
        issues += check_auth_params(auth.auth_type, auth.auth_params)
        if auth.auth_type not in PROVIDER_AUTH_TYPES:
            issues.append(f'auth_type "{auth.auth_type}" can\'t be used to call a provider')
        if auth.auth_type in SECRET_AUTH_TYPES and resolve_secret(auth.secret_ref, env) is None:
            issues.append(f'secret_ref "{auth.secret_ref}" is not resolvable (set the variable it names in .env)')

    # Request + watermark
    template = feed.request_params.get("base_url_template")
    if not template:
        issues.append("request_params.base_url_template is missing")
    else:
        identity = [str(k) for k in feed.request_params.get("identity") or []]
        unknown = [p for p in extract_placeholders(template) if p not in identity and p not in RUNTIME_PLACEHOLDERS]
        if unknown:
            issues.append(f"placeholders not in request_params.identity or runtime values: {', '.join(unknown)}")
    if feed.request_params.get("iterate") != "field":
        issues.append(f'request_params.iterate "{feed.request_params.get("iterate")}" is not supported (only "field")')
    if fc.watermark.get("strategy") not in STRATEGIES:
        issues.append(f'watermark.strategy "{fc.watermark.get("strategy")}" is not one of {", ".join(STRATEGIES)}')
    if not feed.fields:
        issues.append("projection has no fields for this feed")
    if feed.landing_target.get("table") != LANDING_TABLE:
        warnings.append(f'landing_target.table is "{feed.landing_target.get("table")}", expected "{LANDING_TABLE}"')

    if issues:
        return ConfigCheckResult(status="fail", issues=issues + warnings)
    return ConfigCheckResult(status="warn" if warnings else "pass", issues=warnings)
