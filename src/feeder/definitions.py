"""Start here: loads .env, then everything in defs/ (the FetchRunComponent instance)."""

from pathlib import Path

import dagster as dg
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")


@dg.definitions
def defs() -> dg.Definitions:
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
