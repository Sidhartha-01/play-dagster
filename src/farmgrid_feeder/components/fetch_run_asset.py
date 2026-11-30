"""The fetch-run asset for one feed: partitions, checks, metadata. All fetch logic is in FetchRunService."""

import re
from collections.abc import Mapping

import dagster as dg

from farmgrid_feeder.errors import ConexError, FetchRunConfigError, PartitionNotAllowedError
from farmgrid_feeder.models import LANDING_TABLE, FeedProjection, FetchRunReport
from farmgrid_feeder.resources import FetchRunResource
from farmgrid_feeder.services.watermark import WatermarkStrategy

RECORDS_COMPLETE = "fetch_run_records_complete"
LANDING_TARGET = "fetch_run_landing_target"


class FetchRunConfig(dg.Config):
    """Launchpad run config: the partition picks the day / hour; this narrows the fields."""

    field_ids: list[str] | None = None


# input: any slug; output: identifier ("rstt-oneday" → "rstt_oneday")
def to_identifier(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", value).strip("_").lower()


# input: strategy, timezone, start date (yyyy-mm-dd); output: daily / hourly partitions that INCLUDE the current
#        (in-progress) day / hour — Dagster's default (end_offset=0) only has completed ones, but fetch runs target now
def fetch_run_partitions(strategy: WatermarkStrategy, tz: str, start_date: str) -> dg.TimeWindowPartitionsDefinition:
    if strategy.hourly:
        return dg.HourlyPartitionsDefinition(start_date=f"{start_date}-00:00", timezone=tz, end_offset=1)
    return dg.DailyPartitionsDefinition(start_date=start_date, timezone=tz, end_offset=1)


# input: run tags, retry number, run id; output: (conex trigger, parent correlation id)
def resolve_trigger(tags: Mapping[str, str], retry_number: int, run_id: str) -> tuple[str, str | None]:
    parent = tags.get("dagster/parent_run_id")
    if retry_number > 0 or parent:
        return "retry", parent or run_id
    if tags.get("dagster/backfill"):
        return "backfill", None
    if tags.get("dagster/schedule_name"):
        return "schedule", None
    return "manual", None


# input: report; output: materialization metadata (counts + a per-field table)
def report_metadata(report: FetchRunReport) -> dict:
    columns = ["field_id", "live", "landed", "operation", "feed_payload_number", "issue"]
    rows = [dg.TableRecord({c: None if getattr(o, c) is None else str(getattr(o, c)) for c in columns})
            for o in report.outcomes]
    run = report.fetch_run
    return {
        "fetch_run_number": run.fetch_run_number,
        "fetch_run_state": run.state,
        "records_landed": run.records_landed,
        "records_failed": run.records_failed,
        "fields": dg.MetadataValue.table(rows, dg.TableSchema(columns=[dg.TableColumn(c) for c in columns])),
        "redacted_urls": dg.MetadataValue.json([o.redacted_url for o in report.outcomes if o.redacted_url]),
        "config_warnings": dg.MetadataValue.json(report.check.issues),
    }


# input: report; output: check results (both WARN, non-blocking)
def report_checks(report: FetchRunReport) -> list[dg.AssetCheckResult]:
    table = report.feed.landing_target.get("table")
    return [
        dg.AssetCheckResult(check_name=RECORDS_COMPLETE, passed=report.fetch_run.state == "success",
                            severity=dg.AssetCheckSeverity.WARN, metadata={"state": report.fetch_run.state}),
        dg.AssetCheckResult(check_name=LANDING_TARGET, passed=table == LANDING_TABLE,
                            severity=dg.AssetCheckSeverity.WARN, metadata={"landing_target_table": str(table)}),
    ]


# input: feed, strategy, asset key prefix, group, partition start, default fields; output: the fetch-run asset
def build_fetch_run_asset(feed: FeedProjection, strategy: WatermarkStrategy, *, key_prefix: list[str], group_name: str,
                          partition_start: str, default_field_ids: list[str] | None) -> dg.AssetsDefinition:
    key = dg.AssetKey([*key_prefix, to_identifier(feed.provider.slug), to_identifier(feed.feed_slug.split("/")[-1])])
    feed_number = feed.feed_number

    @dg.asset(
        key=key,
        group_name=group_name,
        kinds={"api"},
        description=f"{feed.feed_name or feed.feed_slug}: conex feed {feed_number}, landed in {LANDING_TABLE}",
        partitions_def=fetch_run_partitions(strategy, feed.fetch_config.timezone, partition_start),
        pool=f"provider_{to_identifier(feed.provider.slug)}",
        tags={"provider": to_identifier(feed.provider.slug)},
        check_specs=[
            dg.AssetCheckSpec(RECORDS_COMPLETE, asset=key, description="every field landed (fetch run state = success)"),
            dg.AssetCheckSpec(LANDING_TARGET, asset=key, description=f"landing_target.table is {LANDING_TABLE}"),
        ],
        metadata={"feed_number": feed_number, "feed_slug": feed.feed_slug, "schedule": feed.fetch_config.schedule_expr or "",
                  "timezone": feed.fetch_config.timezone, "watermark_strategy": strategy.name,
                  "backfillable": strategy.backfillable},
    )
    def _fetch_run(context: dg.AssetExecutionContext, config: FetchRunConfig, fetch_run: FetchRunResource) -> dg.MaterializeResult:
        trigger, parent = resolve_trigger(context.run.tags, context.retry_number, context.run.run_id)
        try:
            current = fetch_run.projection().feed(feed_number)
            if current is None:
                raise FetchRunConfigError(f"feed {feed_number} is no longer in the fetch run projection")
            report = fetch_run.fetch_run_service().run(
                current, partition_key=context.partition_key, trigger=trigger, correlation_id=context.run.run_id,
                parent_correlation_id=parent, attempt=context.retry_number + 1,
                field_ids=config.field_ids or default_field_ids, log=context.log)
        except (FetchRunConfigError, PartitionNotAllowedError, ConexError) as error:
            raise dg.Failure(description=str(error)) from error

        if report.fetch_run.state == "failed":
            raise dg.Failure(description=f"fetch run {report.fetch_run.fetch_run_number} failed: nothing landed",
                             metadata=report_metadata(report))
        return dg.MaterializeResult(metadata=report_metadata(report), check_results=report_checks(report))

    return _fetch_run
