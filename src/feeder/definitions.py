"""Start here: loads .env, then builds every feed in projection.json with FetchRunComponent
(assets, checks, jobs, schedules and the two API-client resources)."""

from pathlib import Path

import dagster as dg
from dotenv import load_dotenv

from feeder.component import FetchRunComponent

load_dotenv(Path(__file__).resolve().parents[2] / ".env")

fetch_runs = FetchRunComponent(
    stopped_schedules=[1187210808],     # MeteoBlue starts OFF: every run uses the paid quota
)


@dg.definitions
def defs() -> dg.Definitions:
    return fetch_runs.build_defs(context=None)    # build_defs doesn't use the context
