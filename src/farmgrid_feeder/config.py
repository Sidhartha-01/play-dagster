"""Loads configs/<ENVIRONMENT>.yml and expands ${VAR} from the environment."""

import os
import re
from collections.abc import Mapping
from pathlib import Path

import yaml
from pydantic import Field

from farmgrid_feeder.models import CamelModel

CONFIGS_DIR = Path(__file__).parent / "configs"
_VAR = re.compile(r"\$\{([A-Za-z0-9_]+)\}")


class ApiServerConfig(CamelModel):
    base_url: str = ""
    # endpoint key → POST path (":name" placeholders are filled per call)
    endpoints: dict[str, str] = Field(default_factory=dict)
    timeout_ms: int = 10000
    max_attempts: int = 3
    backoff_ms: int = 1000


class AppConfig(CamelModel):
    environment: str = "development"
    conex_api_server: ApiServerConfig = Field(default_factory=ApiServerConfig)
    farmgrid_api_server: ApiServerConfig = Field(default_factory=ApiServerConfig)
    provider_user_agent: str = "farmgrid-feeder"
    ca_bundle: str | None = None
    projection_path: str | None = None


# input: environment name (default $ENVIRONMENT, else development), env mapping; output: AppConfig
def load_config(environment: str | None = None, env: Mapping[str, str] | None = None) -> AppConfig:
    env = os.environ if env is None else env
    environment = (environment or env.get("ENVIRONMENT") or "development").lower()
    path = CONFIGS_DIR / f"{environment}.yml"
    if not path.is_file():
        raise FileNotFoundError(f"no config for environment '{environment}' at {path}")
    text = _VAR.sub(lambda m: env.get(m.group(1), ""), path.read_text())
    config = AppConfig.model_validate({**(yaml.safe_load(text) or {}), "environment": environment})
    config.ca_bundle = config.ca_bundle or None
    config.projection_path = config.projection_path or None
    return config
