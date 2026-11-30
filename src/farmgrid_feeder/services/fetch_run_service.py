"""One fetch run for one feed and one partition. No Dagster imports.

config check → backfill guard → open fetch run (conex) →
  per field: provider GET → POST payload to farmgrid (farmgrid writes the conex fetch record + feed_payloads row) →
close fetch run (conex computes totals and state). Close always runs.
"""

import logging
from datetime import UTC, datetime
from typing import Any

from farmgrid_feeder.errors import FetchRunConfigError, LandingError, ProviderError
from farmgrid_feeder.gateways.conex_gateway import ConexGateway
from farmgrid_feeder.gateways.farmgrid_gateway import FarmgridGateway
from farmgrid_feeder.gateways.provider_gateway import ProviderGateway
from farmgrid_feeder.models import FeedProjection, FetchRunReport, FetchRunWindow, FieldIdentity, FieldOutcome, UnlandedFailure
from farmgrid_feeder.services.config_check import check_feed
from farmgrid_feeder.services.request_builder import build_request, resolve_secret
from farmgrid_feeder.services.watermark import get_strategy


class FetchRunService:
    def __init__(self, conex: ConexGateway, farmgrid: FarmgridGateway, provider: ProviderGateway) -> None:
        self._conex = conex
        self._farmgrid = farmgrid
        self._provider = provider

    # input: feed (from the projection), partition key, trigger, correlation id (Dagster run id), parent, attempt,
    #        optional field filter, logger; output: FetchRunReport.
    # Raises FetchRunConfigError / PartitionNotAllowedError before any fetch run is opened.
    def run(self, feed: FeedProjection, *, partition_key: str, trigger: str, correlation_id: str,
            parent_correlation_id: str | None = None, attempt: int = 1, field_ids: list[str] | None = None,
            log: Any = None) -> FetchRunReport:
        log = log or logging.getLogger(__name__)
        check = check_feed(feed)
        if check.status == "fail":
            raise FetchRunConfigError("config check failed: " + " | ".join(check.issues))
        for warning in check.issues:
            log.warning(warning)

        tz = feed.fetch_config.timezone
        strategy = get_strategy(feed.fetch_config.watermark)
        strategy.assert_allowed(partition_key, datetime.now(UTC), tz)
        window = strategy.window(partition_key, tz, feed.fetch_config.watermark)

        fields = [f for f in feed.fields if not field_ids or f.field_id in field_ids]
        if not fields:
            raise FetchRunConfigError(f"no fields to fetch (filter: {field_ids})")

        fetch_run = self._conex.open_fetch_run(
            feed_number=feed.feed_number, trigger=trigger, window=window, records_expected=len(fields),
            correlation_id=correlation_id, attempt=attempt, parent_correlation_id=parent_correlation_id)
        log.info(f"opened fetch run {fetch_run.fetch_run_number} ({trigger}, partition {partition_key}, {len(fields)} fields)")

        secret = resolve_secret(feed.auth_profile.secret_ref) if feed.auth_profile else None
        outcomes: list[FieldOutcome] = []
        try:
            for field in fields:
                outcomes.append(self._fetch_and_land(feed, field, window, partition_key, fetch_run.fetch_run_number, secret, log))
        finally:
            # Every field that didn't land, including ones never reached if the loop raised
            by_key = {o.source_record_key: o for o in outcomes}
            unlanded: list[UnlandedFailure] = []
            for field in fields:
                key = f"{field.field_id}:{partition_key}"
                outcome = by_key.get(key)
                if outcome is None:
                    unlanded.append(UnlandedFailure(key=key, error="not attempted: fetch run stopped early"))
                elif outcome.landed != "pass":
                    unlanded.append(UnlandedFailure(key=key, error=outcome.issue or "unknown error"))
            closed = self._conex.close_fetch_run(fetch_run.fetch_run_number, unlanded)
        log.info(f"closed fetch run {closed.fetch_run_number}: {closed.state} "
                 f"({closed.records_landed} landed, {closed.records_failed} failed)")
        return FetchRunReport(feed=feed, partition_key=partition_key, window=window, fetch_run=closed,
                              outcomes=outcomes, check=check)

    # input: feed, field, window, partition key, fetch run number, secret, logger; output: the field's outcome
    def _fetch_and_land(self, feed: FeedProjection, field: FieldIdentity, window: FetchRunWindow, partition_key: str,
                        fetch_run_number: int, secret: str | None, log: Any) -> FieldOutcome:
        outcome = FieldOutcome(field_id=field.field_id, source_record_key=f"{field.field_id}:{partition_key}")
        try:
            request = build_request(feed, field, window.runtime, secret)
            outcome.redacted_url = request.redacted_url
            payload = _as_payload(self._provider.get(request, feed.fetch_config.timeout_seconds))
            outcome.live = "pass"
        except ProviderError as error:
            outcome.live, outcome.issue = "fail", str(error)
            log.warning(f"provider call failed for field {field.field_id}: {error}")
            return outcome
        try:
            result = self._farmgrid.land_feed_payload(
                fetch_run_number=fetch_run_number, source_record_key=outcome.source_record_key, field_id=field.field_id,
                payload=payload,
                request_params={"url": request.redacted_url, "partition": partition_key, "identity": field.as_dict()})
            outcome.landed, outcome.operation, outcome.feed_payload_number = "pass", result.operation, result.feed_payload_number
        except LandingError as error:
            outcome.landed, outcome.issue = "fail", str(error)
            log.error(f"landing failed for field {field.field_id}: {error}")
        return outcome


# input: parsed provider JSON; output: non-empty object (arrays wrapped as {"items": [...]}), or ProviderError
def _as_payload(parsed: Any) -> dict:
    if isinstance(parsed, list) and parsed:
        return {"items": parsed}
    if isinstance(parsed, dict) and parsed:
        return parsed
    raise ProviderError("provider returned an empty response")
