"""Typed errors for fetch runs."""


class FetchRunError(Exception):
    """Base class."""


class FetchRunConfigError(FetchRunError):
    """The feed can't be run: not in the projection, config check failed, no fields."""


class PartitionNotAllowedError(FetchRunError):
    """The partition can't be fetched (a past day for a forecast feed, a past hour for a snapshot feed)."""


class ProviderError(FetchRunError):
    """Building or making the provider call failed (missing placeholder, HTTP error, timeout, bad / empty JSON)."""


class ConexError(FetchRunError):
    """A conex-api-server call failed."""


class LandingError(FetchRunError):
    """farmgrid-api-server could not land a feed payload."""
