"""Loads the versioned fetch run projection (a stub JSON file today; published by conex later)."""

import json
from pathlib import Path

from farmgrid_feeder.errors import FetchRunConfigError
from farmgrid_feeder.models import SUPPORTED_PROJECTION_VERSIONS, FetchRunProjection

DEFAULT_PROJECTION_PATH = Path(__file__).parent / "fetch_run_projection.v1.json"


# input: projection file path (default: the bundled v1 stub); output: validated FetchRunProjection
def load_fetch_run_projection(path: str | Path | None = None) -> FetchRunProjection:
    path = Path(path) if path else DEFAULT_PROJECTION_PATH
    if not path.is_file():
        raise FetchRunConfigError(f"fetch run projection not found: {path}")
    projection = FetchRunProjection.model_validate(json.loads(path.read_text()))
    if projection.projection_version not in SUPPORTED_PROJECTION_VERSIONS:
        raise FetchRunConfigError(f"fetch run projection version {projection.projection_version} is not supported "
                                  f"(supported: {sorted(SUPPORTED_PROJECTION_VERSIONS)})")
    return projection
