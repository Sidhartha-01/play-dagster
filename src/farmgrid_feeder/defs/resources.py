"""Resources shared by every fetch-run asset."""

import dagster as dg

from farmgrid_feeder.resources import FetchRunResource


@dg.definitions
def resources() -> dg.Definitions:
    return dg.Definitions(resources={"fetch_run": FetchRunResource()})
