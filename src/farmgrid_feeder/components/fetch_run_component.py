"""FetchRunComponent: one instance per feed (defs/fetch_runs/<name>/defs.yaml) → asset + checks + job + schedule.

The yaml says WHICH feed and how to run it here; everything about the feed (URL, auth, cron, timezone,
watermark, fields) comes from the fetch run projection.
"""

import logging
from typing import Literal

import dagster as dg

from farmgrid_feeder.components.fetch_run_asset import build_fetch_run_asset, to_identifier
from farmgrid_feeder.config import load_config
from farmgrid_feeder.models import FeedProjection
from farmgrid_feeder.projections.fetch_run_projection import load_fetch_run_projection
from farmgrid_feeder.services.config_check import check_feed
from farmgrid_feeder.services.watermark import WatermarkStrategy, get_strategy

log = logging.getLogger(__name__)


class FetchRunComponent(dg.Component, dg.Model, dg.Resolvable):
    """A fetch run for one feed of the fetch run projection."""

    feed_number: int
    partition_start: str
    schedule_status: Literal["RUNNING", "STOPPED"] = "STOPPED"
    default_field_ids: list[str] | None = None
    asset_key_prefix: list[str] = ["landing"]
    group_name: str = "fetch_runs"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        feed = load_fetch_run_projection(load_config().projection_path).feed(self.feed_number)
        if feed is None:
            log.error("feed %s is not in the fetch run projection; nothing built for %s", self.feed_number, context.path)
            return dg.Definitions()
        check = check_feed(feed, env={})  # secrets are checked at run time, not at load time
        structural = [i for i in check.issues if not i.startswith("secret_ref") and not i.startswith("landing_target")]
        if check.status == "fail" and structural:
            log.error("feed %s can't be built: %s", self.feed_number, " | ".join(structural))
            return dg.Definitions()

        strategy = get_strategy(feed.fetch_config.watermark)
        asset = build_fetch_run_asset(feed, strategy, key_prefix=self.asset_key_prefix, group_name=self.group_name,
                                      partition_start=self.partition_start, default_field_ids=self.default_field_ids)
        name = f"fetch_run_{to_identifier(feed.feed_slug)}"
        job = dg.define_asset_job(
            name=f"{name}_job",
            selection=[asset.key],
            # feed_number: dagster.yaml allows one run per feed at a time; max_runtime stops a hung run
            run_tags={"feed_number": str(feed.feed_number),
                      "dagster/max_runtime": str(feed.fetch_config.timeout_seconds * max(1, len(feed.fields)) + 60)},
        )
        schedules = [self._schedule(feed, strategy, job, f"{name}_schedule")] if feed.fetch_config.schedule_kind == "cron" else []
        return dg.Definitions(assets=[asset], jobs=[job], schedules=schedules)

    # input: feed, strategy, job, name; output: schedule whose ticks request the CURRENT day / hour
    #   (build_schedule_from_partitioned_job would request the previous, completed partition)
    def _schedule(self, feed: FeedProjection, strategy: WatermarkStrategy, job, name: str) -> dg.ScheduleDefinition:
        tz = feed.fetch_config.timezone

        @dg.schedule(name=name, cron_schedule=feed.fetch_config.schedule_expr, execution_timezone=tz, job=job,
                     default_status=dg.DefaultScheduleStatus(self.schedule_status),
                     description=f"{feed.feed_slug}: {feed.fetch_config.schedule_expr} ({tz})")
        def _tick(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
            partition_key = strategy.partition_key_for(context.scheduled_execution_time, tz)
            return dg.RunRequest(run_key=f"{feed.feed_number}:{partition_key}", partition_key=partition_key)

        return _tick
