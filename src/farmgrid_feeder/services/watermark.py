"""Watermark strategies (fetch_config.watermark.strategy): partition granularity, run window, backfill rule."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from farmgrid_feeder.errors import FetchRunConfigError, PartitionNotAllowedError
from farmgrid_feeder.models import FetchRunWindow

DAILY_FORMAT = "%Y-%m-%d"
HOURLY_FORMAT = "%Y-%m-%d-%H:%M"   # Dagster's hourly partition key format


@dataclass(frozen=True)
class WatermarkStrategy:
    name: str
    hourly: bool
    # False when the provider only returns current data, so past partitions can't be fetched
    backfillable: bool
    # watermark key holding the window length in days (None = one partition long)
    days_key: str | None = None

    @property
    def partition_format(self) -> str:
        return HOURLY_FORMAT if self.hourly else DAILY_FORMAT

    # input: a moment, feed timezone; output: the partition key containing it
    def partition_key_for(self, moment: datetime, tz: str) -> str:
        local = moment.astimezone(ZoneInfo(tz))
        return (local.replace(minute=0, second=0, microsecond=0) if self.hourly else local).strftime(self.partition_format)

    # input: partition key, timezone, watermark config; output: [start, end) window + {"date": partition date}
    def window(self, partition_key: str, tz: str, watermark: dict[str, Any]) -> FetchRunWindow:
        start = datetime.strptime(partition_key, self.partition_format).replace(tzinfo=ZoneInfo(tz))
        if self.days_key:
            try:
                days = max(1, int(watermark.get(self.days_key) or 1))
            except (TypeError, ValueError):
                days = 1
            end = start + timedelta(days=days)
        else:
            end = start + (timedelta(hours=1) if self.hourly else timedelta(days=1))
        return FetchRunWindow(start=int(start.timestamp()), end=int(end.timestamp()),
                              runtime={"date": start.strftime(DAILY_FORMAT)})

    # input: partition key, now, timezone; output: void, or PartitionNotAllowedError for a past partition
    def assert_allowed(self, partition_key: str, now: datetime, tz: str) -> None:
        current = self.partition_key_for(now, tz)
        if not self.backfillable and partition_key != current:
            raise PartitionNotAllowedError(
                f"{self.name} feeds only return current data: only partition {current} can be fetched, not {partition_key}")


STRATEGIES = {s.name: s for s in [
    WatermarkStrategy("date_window", hourly=False, backfillable=True, days_key="date_window_days"),   # USNO
    WatermarkStrategy("query_window", hourly=False, backfillable=False, days_key="forecast_days"),   # MeteoBlue
    WatermarkStrategy("snapshot", hourly=True, backfillable=False),                                  # Open-Meteo
]}


# input: watermark config; output: its strategy, or FetchRunConfigError
def get_strategy(watermark: dict[str, Any]) -> WatermarkStrategy:
    name = watermark.get("strategy")
    if name not in STRATEGIES:
        raise FetchRunConfigError(f'watermark.strategy "{name}" is not one of {", ".join(STRATEGIES)}')
    return STRATEGIES[name]
