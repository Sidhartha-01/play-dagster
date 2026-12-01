"""FetchRunComponent: for every feed in the fetch run projection, build
an AssetSpec + asset, an asset check, a job and a schedule.

Adding a feed = adding it to projection.json (then reload). No code or yaml change.
"""

import dagster as dg

from feeder.fetch_run import run_fetch
from feeder.fetch_run_helper import Feed, load_projection
from feeder.resources import ConexApiClient, FarmgridApiClient, api_clients

CHECK_NAME = "all_locations_landed"


def name(feed: Feed) -> str:
    """The dataset name as a Dagster job/schedule/op name (only letters, digits and _ are allowed there):
    open-meteo.current-weather-conditions → open_meteo_current_weather_conditions."""
    return feed.dataset_name.replace(".", "_").replace("-", "_")


def asset_spec(feed: Feed) -> dg.AssetSpec:
    """What the asset is. Its key is the dataset name, e.g. open-meteo.current-weather-conditions."""
    return dg.AssetSpec(
        key=feed.dataset_name,
        description=feed.feed_name,
        group_name="fetch_runs",
        kinds={"api"},
        tags={"provider": feed.provider.slug},
        metadata={
            "dataset": feed.dataset_name,
            "feed_number": feed.feed_number,
            "schedule": feed.fetch_config.schedule_expr,
            "timezone": feed.fetch_config.timezone,
            "locations": len(feed.locations),
        },
    )


def result_metadata(result: dict) -> dict:
    """Run metadata shown in the UI: fetch run number, state, and one row per location."""
    columns = ["location", "status", "url", "error"]
    rows = [dg.TableRecord({c: row[c] for c in columns}) for row in result["locations"]]
    return {
        "fetch_run_number": result["fetch_run_number"],
        "state": result["state"],
        "date": result["date"],
        "locations": dg.MetadataValue.table(rows, dg.TableSchema(columns=[dg.TableColumn(c) for c in columns])),
    }


def fetch_run_asset(feed: Feed, spec: dg.AssetSpec) -> dg.AssetsDefinition:
    """The asset: runs one fetch run for the feed, then reports the check."""
    check = dg.AssetCheckSpec(CHECK_NAME, asset=spec.key, description="every location landed in this fetch run")

    @dg.multi_asset(specs=[spec], check_specs=[check], name=name(feed))
    def _fetch(context: dg.AssetExecutionContext, conex_api_client: ConexApiClient,
               farmgrid_api_client: FarmgridApiClient):
        trigger = "schedule" if context.run.tags.get("dagster/schedule_name") else "manual"
        result = run_fetch(feed, context.run.run_id, trigger, conex_api_client, farmgrid_api_client, context.log)

        if result["state"] == "failed":
            raise dg.Failure(f"fetch run {result['fetch_run_number']}: no location landed",
                             metadata=result_metadata(result))
        yield dg.MaterializeResult(asset_key=spec.key, metadata=result_metadata(result))
        yield dg.AssetCheckResult(asset_key=spec.key, check_name=CHECK_NAME,
                                  passed=result["state"] == "success", severity=dg.AssetCheckSeverity.WARN)

    return _fetch


class FetchRunComponent(dg.Component, dg.Model, dg.Resolvable):
    """Builds one asset + check + job + schedule for every feed in the fetch run projection,
    plus the two API-client resources those assets use."""

    projection_path: str | None = None      # default: the bundled projection.json
    stopped_schedules: list[int] = []       # feed numbers whose schedule starts OFF

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        assets, jobs, schedules = [], [], []
        for feed in load_projection(self.projection_path):
            spec = asset_spec(feed)
            asset = fetch_run_asset(feed, spec)
            job = dg.define_asset_job(f"{name(feed)}_job", selection=[spec.key],
                                      run_tags={"feed_number": str(feed.feed_number)})
            stopped = feed.feed_number in self.stopped_schedules
            schedule = dg.ScheduleDefinition(
                name=f"{name(feed)}_schedule",
                job=job,
                cron_schedule=feed.fetch_config.schedule_expr,
                execution_timezone=feed.fetch_config.timezone,
                default_status=dg.DefaultScheduleStatus.STOPPED if stopped else dg.DefaultScheduleStatus.RUNNING,
            )
            assets.append(asset)
            jobs.append(job)
            schedules.append(schedule)
        # + the two API clients the assets ask for (conex_api_client, farmgrid_api_client)
        return dg.Definitions(assets=assets, jobs=jobs, schedules=schedules, resources=api_clients())
