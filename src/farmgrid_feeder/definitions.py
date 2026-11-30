"""Composition root (like the servers' server.ts): loads .env, then every component instance and definitions file in defs/."""

from pathlib import Path

import dagster as dg
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@dg.definitions
def defs() -> dg.Definitions:
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
