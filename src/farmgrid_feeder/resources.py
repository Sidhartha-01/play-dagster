"""FetchRunResource: builds the gateways and the fetch-run service from configs/<ENVIRONMENT>.yml."""

import dagster as dg

from farmgrid_feeder.config import AppConfig, load_config
from farmgrid_feeder.gateways.conex_gateway import ConexGateway
from farmgrid_feeder.gateways.farmgrid_gateway import FarmgridGateway
from farmgrid_feeder.gateways.http_client import HttpClient
from farmgrid_feeder.gateways.provider_gateway import ProviderGateway
from farmgrid_feeder.models import FetchRunProjection
from farmgrid_feeder.projections.fetch_run_projection import load_fetch_run_projection
from farmgrid_feeder.services.fetch_run_service import FetchRunService


class FetchRunResource(dg.ConfigurableResource):
    """Optional overrides; anything unset comes from the config file (which reads .env)."""

    environment: str | None = None
    projection_path: str | None = None

    # input: none; output: app config
    def config(self) -> AppConfig:
        return load_config(self.environment)

    # input: none; output: the current fetch run projection (re-read every run, so edits apply without a reload)
    def projection(self) -> FetchRunProjection:
        return load_fetch_run_projection(self.projection_path or self.config().projection_path)

    # input: none; output: FetchRunService wired to conex, farmgrid and the providers
    def fetch_run_service(self) -> FetchRunService:
        config = self.config()
        verify = config.ca_bundle or True
        return FetchRunService(
            conex=ConexGateway(HttpClient(config.conex_api_server, verify)),
            farmgrid=FarmgridGateway(HttpClient(config.farmgrid_api_server, verify)),
            provider=ProviderGateway(config.provider_user_agent),
        )
