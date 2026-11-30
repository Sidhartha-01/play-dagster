"""All data shapes: the fetch run projection (input), the fetch run (conex), and what a run produces."""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

LANDING_TABLE = "landing_zone.feed_payloads"
SUPPORTED_PROJECTION_VERSIONS = {1}


class CamelModel(BaseModel):
    """camelCase on the wire (projection JSON, server APIs), snake_case in Python."""

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="ignore")

    # input: none; output: camelCase dict for request bodies
    def to_wire(self) -> dict:
        return self.model_dump(by_alias=True, mode="json")


# ───────────────────────── Fetch run projection (versioned JSON) ─────────────────────────

class Provider(CamelModel):
    slug: str
    name: str = ""


class Dataset(CamelModel):
    dataset_number: int
    delivery_methods: list[str] = Field(default_factory=list)
    supported_auth: list[str] = Field(default_factory=list)


class AuthProfile(CamelModel):
    auth_profile_number: int
    auth_type: str
    auth_params: dict[str, Any] = Field(default_factory=dict)
    # A reference (env:NAME, none://…), never the secret itself
    secret_ref: str | None = None
    status: str = "active"


class FetchConfig(CamelModel):
    fetch_config_number: int
    schedule_kind: str
    schedule_expr: str | None = None
    timezone: str = "UTC"
    watermark: dict[str, Any] = Field(default_factory=dict)
    retry_policy: dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: int = 600


class FieldIdentity(BaseModel):
    """One field the feed runs for: fieldId + the values its URL placeholders need."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    field_id: str = Field(alias="fieldId")

    # input: placeholder name; output: its value, or None when missing
    def value(self, name: str) -> Any:
        return self.field_id if name == "fieldId" else (self.model_extra or {}).get(name)

    # input: none; output: the field as the original JSON object
    def as_dict(self) -> dict[str, Any]:
        return self.model_dump(by_alias=True)


class FeedProjection(CamelModel):
    """Everything one feed's fetch run needs, for one provider."""

    feed_number: int
    feed_slug: str
    feed_name: str = ""
    fetch_method: str
    status: str = "active"
    provider: Provider
    dataset: Dataset | None = None
    request_params: dict[str, Any] = Field(default_factory=dict)
    auth_profile: AuthProfile | None = None
    fetch_config: FetchConfig
    landing_target: dict[str, Any] = Field(default_factory=dict)
    fields: list[FieldIdentity] = Field(default_factory=list)


class FetchRunProjection(CamelModel):
    projection_name: Literal["fetch_run_projection"]
    projection_version: int
    generated_at: str | None = None
    source: str | None = None
    feeds: list[FeedProjection] = Field(default_factory=list)

    # input: feed number; output: that feed, or None
    def feed(self, feed_number: int) -> FeedProjection | None:
        return next((f for f in self.feeds if f.feed_number == feed_number), None)


# ───────────────────────── Fetch run (conex) and its results ─────────────────────────

class FetchRunWindow(BaseModel):
    """[start, end) in epoch seconds + runtime placeholder values, e.g. {"date": "2026-11-30"}."""

    start: int
    end: int
    runtime: dict[str, str] = Field(default_factory=dict)


class UnlandedFailure(CamelModel):
    """A field that never reached landing; reported to conex on close."""

    key: str
    error: str


class FetchRun(CamelModel):
    """Number-only projection of feeder_ops.fetch_runs returned by conex."""

    fetch_run_number: int
    state: str
    records_expected: int | None = None
    records_landed: int = 0
    records_failed: int = 0
    bytes_landed: int | None = None


class BuiltRequest(BaseModel):
    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    # URL before auth was applied: safe to log and store
    redacted_url: str


class ConfigCheckResult(BaseModel):
    status: Literal["pass", "warn", "fail"]
    issues: list[str] = Field(default_factory=list)


class FeedPayloadLandResult(CamelModel):
    """POST /landing-zone/feed-payloads → content.operation + content.feedPayload."""

    operation: str
    feed_payload_number: int
    fetch_record_number: int


FieldStatus = Literal["pass", "fail", "skip"]


class FieldOutcome(BaseModel):
    field_id: str
    source_record_key: str
    live: FieldStatus = "skip"
    landed: FieldStatus = "skip"
    operation: str | None = None
    feed_payload_number: int | None = None
    redacted_url: str | None = None
    issue: str | None = None


class FetchRunReport(BaseModel):
    feed: FeedProjection
    partition_key: str
    window: FetchRunWindow
    fetch_run: FetchRun
    outcomes: list[FieldOutcome] = Field(default_factory=list)
    check: ConfigCheckResult
