# Plan 2: revised design (recommended)

The recommended plan. The first design is in plan1.md.

## Context

**Today:** every feed loops over `locations.json`, which is a list of points. That is wrong in three ways:
1. **Not every feed is a point.** USGS 3DEP needs an area: the field boundary's bbox. It returns GeoTIFFs, not JSON.
2. **We fetch for every location, not only subscribed ones.** The feed's subscription scope in conex (`subscription_scope` rows → `entity_id`) must decide which fields a run covers.
3. **Not every feed is a pull.** I checked the seed (`conex-api-server/developerDocs/validation-lexicon-feeder-twin/csv/feeder/feeds.csv`, `fetch_configs.csv`):

| Dataset (names from the team's list) | Seed feed number | `fetch_method` | `watermark.strategy` | Data arrives by |
|---|---|---|---|---|
| `usno.sun-moon-one-day` | 4113769851 | api_pull | date_window | Dagster calls the provider |
| `open-meteo.current-weather-conditions` | 6024366629 | api_pull | snapshot | Dagster calls the provider |
| `meteoblue.hourly-weather-forecast` | 1187210808 | api_pull | query_window | Dagster calls the provider |
| `usgs.3dep-terrain` (new; number made up) | 3864210597 | api_pull | snapshot | Dagster calls USGS 3DEP |
| `farmgrid-vault.farm-profile` | 1610800980 | manual_input | event | Vault wizard → `upsertDraft` → `landing_zone.drafts` |
| `farmgrid-vault.field-profile` | 7122027575 | manual_input | event | same, type `field` (carries the boundary KML) |
| `metos-sensor-grid.current-weather-umetos-300` | 7526576432 | stream_mqtt | tumbling_window PT1H | ChirpStack MQTT → Telegraf → landing route |
| `metos-sensor-grid.precipitation-nmetos-180` | 5576390336 | stream_mqtt | tumbling_window PT1H | same |
| `dragino.soil-conditions-dragino-lse01` | 2004243780 | stream_mqtt | tumbling_window PT1H | same |

**How FeederArchitecture §24.2 / §24.5 / §24.6 splits the work:**
- Pull feeds get a job and a schedule.
- Push feeds have no fetch job: their landing route lands each message into the current window's fetch run, and something closes expired windows.
- `event` feeds (manual input) open and close a run per save, inside the route itself.

**Verified while designing:** the 3DEP ImageServer `exportImage` (`https://elevation.nationalmap.gov/arcgis/rest/services/3DEPElevation/ImageServer/exportImage`) returns `image/tiff` for raster functions `None` (DEM), `Slope Degrees` and `Aspect Degrees`, with `bbox`/`bboxSR=4326`/`format=tiff`/`pixelType=F32`/`f=image`, through plain httpx. One call returned a transient 502, which succeeded on retry. So no py3dep or rasterio dependency is needed.

**Constraints kept from earlier:**
- Dagster calls only our servers' POST endpoints (plus providers and the object store).
- Component, AssetSpec, asset checks, schedules.
- No partitions, no sensors, no tests.
- Dataset names `<provider>.<dataset>` are used for asset keys everywhere; job and schedule names use `_`.

---

---

## 1. Principles

1. **Branch once, on `feed.fetch_method`, using the conex vocabulary directly.** There's one **Strategy class per fetch method**: `ApiPull`, `StreamMqtt`, `ManualInput`. A **registry Factory** picks it: `handler_for(feed)` → `_REGISTRY[feed.fetch_method]`. Nothing else checks `fetch_method`, and there's no derived "run kind".
   - If two methods ever behave the same (e.g. `webhook_push` with tumbling windows), one class registers both names: `@register("stream_mqtt", "webhook_push")`.
   - Shared steps (e.g. closing windows) are plain functions (`window_run.py`), not base classes.
2. **Same pattern for provider calls.** There's a `Fetcher` Strategy per call style (`http_json`, `usgs_3dep`), each with two steps: `build_requests` (no network; may skip a field) and `call_provider` (network).
3. **Land verbatim, one path.** Every fetch returns `ProviderResponse(bytes, content_type, record_key, url)`. The bytes go to the object store, and farmgrid gets **one** land request with `landingUri`, `contentType`, `checksum`, `byteSize`, and `payload` (parsed only for JSON). USGS has no special case.
4. **Geometry lives with the field profile.** The profile carries `centroid`, `bbox` and `boundary_geojson`, computed by farmgrid when the boundary is saved. Dagster only reads keys; it never parses KML.
5. **Idempotent by construction:**
   - schedule `run_key = fetch:<dataset>:<window_start>`;
   - request de-duplication by `request_key = sha256(method|url|body)`;
   - `recordId = uuid5(fetchRunNumber, checksum)`, which farmgrid inserts if absent.
6. **Typed outcomes:** `Landed | Failed | AuthFailed | Skipped`. A 401/403 stops the run → `pending_auth`.
7. **Scope is read once per run, inside the run.** A run with no subscribed fields opens nothing and ends `skipped`. There's no network call in the schedule tick.
8. **Contracts first.** The new and changed endpoints are written down in `CONTRACTS.md` for the conex and farmgrid owners to agree before the stubs become the de facto spec.

## 2. Target layout

```
play-dagster/
  plans/plan1.md, plans/plan2.md                (step 0)
  CONTRACTS.md                                  (new) request/response of every endpoint Dagster calls
  src/feeder/
    definitions.py                              (small change)
    component.py                                (rewritten: loops feeds → handler_for(feed))
    fetch_run_helper.py                         (models + load_projection + run_window + window math)
    outcomes.py                                 (new) ProviderResponse, Landed, Failed, AuthFailed, Skipped, state_of()
    fields.py                                   (new) load_fields, MissingInput, read_input
    methods/                                    (new) Strategy + Factory, one class per fetch method
      __init__.py     imports every method module (so @register runs)
      base.py         FetchMethod ABC, register(), handler_for()
      api_pull.py     ApiPull       @register("api_pull")
      stream_mqtt.py  StreamMqtt    @register("stream_mqtt")
      manual_input.py ManualInput   @register("manual_input")
    fetchers/                                   (new) Strategy + Factory per provider-call style
      __init__.py     imports every fetcher module
      base.py         Fetcher ABC, ProviderRequest, ProviderError, register_fetcher(), fetcher_for()
      http_json.py    HttpJson
      usgs_3dep.py    Usgs3dep
    fetch_run.py                                (rewritten) run_pull(): scope → build_requests → open → call_provider → land → close
    window_run.py                               (new) close_windows()
    resources.py                                (extended) + FileStore, new endpoints, new stubs
    projection.json                             (rewritten: 9 feeds)
    subscription_scope.json                     (new) stub scope per feed
    fields/<north-quarter|south-section|west-forty>/field_profile.json   (new)
    locations.json                              (deleted)
    configs/development/serviceConfigs/service.yml   (+2 conex endpoints, land body change)
  .env.example, dagster.yaml, pyproject.toml, README.md, TEAM_BRIEF.md, CODE_WALKTHROUGH.md, CLI_GUIDE.md
```

## 3. File by file

### `src/feeder/fetch_run_helper.py` (models, projection, windows)

**Models:**
- `FetchConfig`:
  - `schedule_kind: str = "cron"` (`cron` | `manual` | `continuous` | `event`);
  - `schedule_expr: str | None = None`;
  - `timezone`, `watermark`, `timeout_seconds` stay as today.
- `Feed` adds:
  - `fetch_method: str`;
  - `config_scope: str = "default"`;
  - `status: str = "active"`;
  - `request_params` defaults to `{}`.
- Properties:
  - `dataset_name` (unchanged);
  - `inputs`: `request_params.get("inputs", [])`;
  - `fetcher`: `request_params.get("fetcher", "http_json")`.

**Functions:**
- `load_projection(path=None)`: version check as today; returns feeds with `status == "active"` and `config_scope != "template"`.
- `run_window(feed, now)`: unchanged (pull windows: snapshot / date_window / query_window).
- **New** `parse_duration(text) -> timedelta` for `PTnM` / `PTnH`, plus `window_cron(window, grace_minutes=2) -> str`:
  - `PT1H` → `"2 * * * *"`;
  - `PTnH` → `"2 */n * * *"`;
  - `PTnM` → `"2-59/n * * * *"` (n must divide 60).

**Removed:** `LOCATIONS_FILE`, `load_locations`, `location_key`, `_url_value`, `build_url`, `call_provider` (the last three move to `fetchers/http_json.py`).

### `src/feeder/outcomes.py` (new)

```python
@dataclass class ProviderResponse: record_key: str; url: str; content: bytes; content_type: str; file_name: str  # file_name e.g. "dem.tif", "payload.json"
@dataclass class Landed:     record_key: str; url: str; landing_uri: str; byte_size: int
@dataclass class Failed:     record_key: str; url: str | None; error: str; status: int | None = None
@dataclass class AuthFailed: record_key: str; url: str | None; status: int
@dataclass class Skipped:    record_key: str; reason: str            # e.g. "missing centroid.elevation_m"

def state_of(outcomes) -> str:
    """pending_auth if any AuthFailed; failed if failures and nothing landed; partial if both; else success."""
```

It also has `row(outcome) -> dict` for the metadata table: `record`, `status`, `url`, `error`.

### `src/feeder/fields.py` (new)

- `FIELDS_DIR = Path(__file__).parent / "fields"`.
- `class MissingInput(Exception)`: carries the dotted name that's missing.
- `load_fields(field_ids: list[str]) -> dict[str, dict]` reads `fields/*/field_profile.json` and keeps those whose `fieldId` is in `field_ids`. It's a stand-in for a farmgrid `getFieldProfiles` POST later, with the same return shape.
- `read_input(field: dict | None, name: str)`:
  - returns `field[name]` (e.g. `centroid`, `bbox`, `boundary_geojson`);
  - raises `MissingInput("field profile")` if the field is None;
  - raises `MissingInput(name)` if the key is absent or null.

There's no INPUTS table: an input is now just a profile key. A feed lists the keys it needs in `requestParams.inputs`. `ApiPull.validate` checks them against `KNOWN_INPUTS = {"centroid", "bbox", "boundary_geojson"}` and fails at load on a typo.

### `src/feeder/fields/<field>/field_profile.json` (3 new files)

```json
{
  "fieldId": "2a697862-ef91-56ea-9fab-2de3d5eae9e7",
  "name": "North Quarter",
  "source": "stand-in for the field.profile feature (farmgrid computes centroid/bbox/boundary from the boundary KML)",
  "centroid": { "latitude": 46.92545, "longitude": -97.23159, "elevation_m": 285,
                "timezone": "America/Chicago", "standard_timezone_offset": -6, "observes_daylight_saving": true },
  "bbox": [-97.2346, 46.9232, -97.2286, 46.9277],
  "boundary_geojson": { "type": "Polygon", "coordinates": [[[-97.2346,46.9232],[-97.2286,46.9232],[-97.2286,46.9277],[-97.2346,46.9277],[-97.2346,46.9232]]] },
  "kml_file": "s3://<bucket>/fields/2a697862-ef91-56ea-9fab-2de3d5eae9e7/boundary.kml"
}
```

**South Section** (`8b9b8cda-370f-5ad9-973b-16b4678a1589`, 46.88285 / -97.25350) and **West Forty** (`32020a16-cfd4-55f6-ae81-3bec3231bb9b`, 46.91115 / -97.27453) have the same shape. The centroids come from the conex seed. The elevations and the ~500 m bbox squares are made up and labelled as such. `kml_file` is kept for reference; Dagster doesn't read it.

### `src/feeder/subscription_scope.json` (new, stub only)

`{ "<feedNumber>": [ {"entityType": "field", "entityId": "...", "identifierScheme": null, "providerEntityKey": null}, … ] }`:
- the 3 weather feeds: all 3 fields;
- USGS: North Quarter and West Forty only, to show the filtering.

Push feeds aren't listed: conex handles their windows.

### `src/feeder/methods/base.py` (new)

```python
class FetchMethod(ABC):
    """How feeds of one fetch method run in Dagster. One subclass per fetch method; picked by handler_for(feed)."""
    def __init__(self, feed: Feed, stopped: bool): self.feed, self.stopped = feed, stopped
    def validate(self) -> None: ...                       # default: nothing; fails `dg check defs` when overridden
    @abstractmethod
    def build_defs(self) -> dg.Definitions: ...
    # shared helpers (plain methods, no deeper hierarchy):
    def name(self) -> str          # dataset name with . and - → _
    def asset_spec(self, kinds, deps=()) -> dg.AssetSpec   # key=dataset_name, group "feeder", tags provider/fetch_method, metadata feed_number/schedule/timezone
    def default_status(self)       # STOPPED if self.stopped else RUNNING

_REGISTRY: dict[str, type[FetchMethod]] = {}
def register(*fetch_methods: str): ...                    # class decorator; one class may serve several methods
def handler_for(feed: Feed, stopped: bool) -> FetchMethod # _REGISTRY[feed.fetch_method]; unknown → ValueError
                                                          # "no handler for fetch method 'ftp_pull' (feed …); add methods/ftp_pull.py"
```

`methods/__init__.py` does `from feeder.methods import api_pull, stream_mqtt, manual_input` as explicit imports, so registration never depends on discovery.

### `src/feeder/methods/api_pull.py`: `@register("api_pull") class ApiPull`

- **`validate()`:**
  - `fetcher_for(feed.fetcher)` exists;
  - every `feed.inputs` is in `KNOWN_INPUTS`;
  - `schedule_kind` is `cron` (needs `schedule_expr`) or `manual`.
- **`build_defs()`:**
  - **Asset:** `@dg.multi_asset(specs=[spec], check_specs=[all_fields_landed], name=self.name())`, with params `context`, `conex_api_client`, `farmgrid_api_client`, `file_store`. It calls `run_pull(feed, run_id, trigger, clients…, context.log)`.
    - If the state is `failed` or `pending_auth`, it raises `dg.Failure` with the metadata.
    - Otherwise it yields `MaterializeResult` (fetch_run_number, state, date, counts, outcomes table) and `AssetCheckResult(passed = no Failed/AuthFailed, WARN)`. Skipped fields don't fail the check; they're shown in the table.
  - **Job:** `{name}_job`, `run_tags={"feed_number": …}` (the concurrency limit stays).
  - **Schedule** (only when `schedule_kind == "cron"`): `@dg.schedule(name=f"{name}_schedule", job, cron_schedule, execution_timezone, default_status)` returns `dg.RunRequest(run_key=f"fetch:{dataset_name}:{window_start}", tags={"trigger": "schedule"})`, where `window_start` comes from `run_window(feed, context.scheduled_execution_time)`. There's no scope call in the tick.
  - **USGS** has `schedule_kind: manual`, so it gets a job only. It's run by hand now; a scope-change or boundary-change trigger comes later (§13.4 backfill).

### `src/feeder/methods/stream_mqtt.py`: `@register("stream_mqtt") class StreamMqtt`

- **`validate()`:** `watermark.strategy == "tumbling_window"` and `watermark.window` parses.
- **`build_defs()`:**
  - **Asset** with `check_specs=[records_arrived]` and the `conex_api_client` param. It calls `close_windows(feed, conex_api_client, context.log)`, then yields `MaterializeResult` (a table of closed windows: fetchRunNumber, start, end, state, landed, failed) and `AssetCheckResult(passed = sum(recordsLanded) > 0, WARN, description "no records in the closed windows: device silent?")`. If no windows were closed, the check fails as a WARN.
  - **Job:** `{name}_close_windows_job`, `run_tags feed_number`.
  - **Schedule:** `{name}_schedule`, `cron = window_cron(watermark.window)`, `run_key = close:<dataset>:<window_end>`.
- Spec `kinds={"mqtt"}`.

### `src/feeder/methods/manual_input.py`: `@register("manual_input") class ManualInput`

**`validate()`:** `watermark.strategy == "event"`.

`build_defs()` returns `dg.Definitions(assets=[spec])`, an **external asset** with `kinds={"form"}` and description "lands through the Vault route; one fetch run per save". There's no job and no schedule.

Pull specs list `deps=["farmgrid-vault.field-profile"]` when they have inputs, so lineage shows Vault field-profile → USNO / Open-Meteo / MeteoBlue / USGS. (`ApiPull` sets this through a constant `FIELD_PROFILE_DATASET`.)

**`webhook_push`:** no seed feed uses it yet, so it isn't registered. A feed with it fails `dg check defs` with the "no handler" message. When one arrives: if it uses tumbling windows, add `"webhook_push"` to `StreamMqtt`'s `@register`; if it's per event, add it to `ManualInput`'s.

### `src/feeder/fetchers/base.py` (new)

```python
@dataclass
class ProviderRequest:
    """One call we will make to the provider, worked out before the fetch run opens."""
    record_key: str          # "<fieldId>:<date>": what the landed record is called
    method: str              # "GET"
    url: str                 # without secrets
    params: dict             # extra request details (e.g. USGS bbox, size, layers)
    # request_key = sha256(method|url|json(params)) as a property → identical requests are made once

class Fetcher(ABC):
    """How one style of provider is called. Two steps, so problems show up before the run opens."""

    @abstractmethod
    def build_requests(self, feed, field_id: str | None, field_values: dict, date: str) -> list[ProviderRequest]:
        """Step 1, no network: turn the feed config + the field's values into the calls to make.
        Raises MissingInput when a value is missing → that field is skipped."""

    @abstractmethod
    def call_provider(self, feed, request: ProviderRequest) -> list[ProviderResponse]:
        """Step 2, network: make the call (adding the API key here) and return the raw responses.
        Raises ProviderError(status) on an HTTP error."""
_FETCHERS: dict[str, Fetcher] = {}; def register_fetcher(name); def fetcher_for(name) -> Fetcher
class ProviderError(Exception): status: int | None
```

`fetchers/__init__.py` explicitly imports `http_json` and `usgs_3dep`.

### `src/feeder/fetchers/http_json.py`: `@register_fetcher("http_json") class HttpJson`

- **`build_requests`** (no network):
  - renders `base_url_template` with `{name.key}` placeholders, regex `\{([\w.]+)\}`;
  - values: `{"date": date, **field_values}`, with a dotted lookup;
  - formats like today (`true`/`false`; `285`, not `285.0`), URL-quoted;
  - appends `query_params`;
  - a missing value raises `MissingInput("centroid.elevation_m")`;
  - returns one `ProviderRequest(record_key=f"{field_id}:{date}", …)`.
  - The API key is **not** added here, so built requests never contain secrets.
- **`call_provider`** (network):
  - adds the auth query param from `auth_profile.secret_ref` (`env:`); if it's unset, a `ProviderError(None, "…not set")`;
  - one GET with `timeout_seconds`, no retry;
  - status ≥ 400 raises `ProviderError(status)`;
  - an empty body is an error;
  - returns `[ProviderResponse(content=resp.content, content_type=resp.headers["content-type"], file_name="payload.json", …)]`.

### `src/feeder/fetchers/usgs_3dep.py`: `@register_fetcher("usgs_3dep") class Usgs3dep`

- **`build_requests`** (no network):
  - needs `field_values["bbox"]`;
  - computes the pixel `size` from the bbox and `resolution_m` (metres per degree at the bbox latitude);
  - one `ProviderRequest` per field whose params are `{bbox, size, layers}`;
  - `record_key = f"{field_id}:{date}"`;
  - `url` is the exportImage base URL.
- **`call_provider`** (network):
  - for each `file_name, raster_function` in `requestParams.layers` (`{"dem": "None", "slope": "Slope Degrees", "aspect": "Aspect Degrees"}`), one GET with `bbox`, `bboxSR=4326`, `imageSR=4326`, `size`, `format=tiff`, `pixelType=F32`, `interpolation=RSP_BilinearInterpolation`, `renderingRule={"rasterFunction": …}`, `f=image`;
  - a non-`image/tiff` response raises `ProviderError`;
  - returns 3 `ProviderResponse(file_name="dem.tif", content_type="image/tiff", …)`.

### `src/feeder/fetch_run.py` (rewritten): `run_pull`

```python
def run_pull(feed, run_id, trigger, conex, farmgrid, file_store, logger) -> dict:
    start, end, date = run_window(feed, now)
    scope     = conex.get_subscription_scope(feed, start, end)                     # read once
    field_ids = sorted({r["entityId"] for r in scope if r["entityType"] == "field"})
    if not field_ids: log "no subscribed fields"; return {state: "skipped", fetch_run_number: None, outcomes: []}

    fields  = load_fields(field_ids)
    fetcher = fetcher_for(feed.fetcher)
    requests, outcomes = {}, []   # request_key → ProviderRequest
    for fid in field_ids:                                       # step 1: build the requests (no network)
        try:
            field_values = {name: read_input(fields.get(fid), name) for name in feed.inputs}
            for req in fetcher.build_requests(feed, fid, field_values, date):
                requests.setdefault(req.request_key, req)        # de-dup: same request → one call
        except MissingInput as m:
            outcomes.append(Skipped(f"{fid}:{date}", f"missing {m}")); logger.warning(...)

    number = conex.open_fetch_run(feed, run_id, trigger, start, end, len(requests))
    try:
        for req in requests.values():
            try:
                for response in fetcher.call_provider(feed, req):   # step 2: call the provider
                    logger.info(the JSON body, else "<n bytes content_type>")
                    outcomes.append(land(response, number, date, farmgrid, file_store))
            except ProviderError as e:
                if e.status in (401, 403): outcomes.append(AuthFailed(...)); break   # stop: don't hammer a revoked key
                outcomes.append(Failed(...))
            except Exception as e: outcomes.append(Failed(...))
    finally:
        run = conex.close_fetch_run(number, summary(outcomes))  # state computed by conex from the counts; stub mirrors state_of()
    return {fetch_run_number, state: run["state"], date, outcomes}

def land(response, number, date, farmgrid, file_store) -> Landed:
    checksum  = sha256(response.content)
    record_id = uuid5(NAMESPACE, f"{number}:{checksum}")       # same run + same bytes → same id → no duplicate
    uri = file_store.put_bytes(response.content, f"{dataset}/{number}/{record_id}/{response.file_name}")
    payload = json.loads(response.content) if response.content_type.startswith("application/json") else None
    farmgrid.land_record(number, record_id, response.record_key, uri, response.content_type, checksum, len(response.content), payload, response.url, date)
    return Landed(...)
```

`summary(outcomes)` gives `{recordsLanded, recordsFailed, recordsSkipped, authFailed: bool, failedRequests: [{recordKey, url, status, error}]}`.

### `src/feeder/window_run.py` (new)

```python
GRACE = timedelta(minutes=2)
def close_windows(feed, conex, logger) -> list[dict]:
    closed = conex.close_window_runs(feed, ended_before=int((now - GRACE).timestamp()))
    for w in closed: logger.info(f"closed window run {w['fetchRunNumber']} {start}–{end}: {state}, {landed} landed")
    if not closed: logger.warning(f"{feed.dataset_name}: no window runs to close (no data arrived?)")
    return closed
```

### `src/feeder/resources.py` (extended)

- `ConexApiClient`:
  - **new** `get_subscription_scope(feed, start, end) -> list[dict]` → `getSubscriptionScope`, `path_params={"feedNumber"}`, body `{windowStart, windowEnd}`;
  - **new** `close_window_runs(feed, ended_before) -> list[dict]` → `closeWindowRuns`, body `{endedBefore}`;
  - `open_fetch_run` is unchanged;
  - `close_fetch_run(number, summary)` sends the body `summary` instead of `{unlandedFailures}`.
- `FarmgridApiClient.land_payload` → **`land_record(...)`**, still the `landFeedPayload` endpoint, with body `{fetchRunNumber, recordId, sourceRecordKey, landingUri, contentType, checksum, byteSize, payload, requestParams: {url, date}}`.
- **New `FileStore(dg.ConfigurableResource)`:**
  - fields `mode: str = "local"` (`local` | `s3`), `root: str`, `bucket: str = ""`;
  - `put_bytes(content, key) -> uri`: local mode writes `<root>/<key>` and returns `file://…`; s3 mode does a lazy `import boto3` → `put_object` and returns `s3://bucket/key`.
  - Not built from `service.yml`, because it isn't our server: it comes from `.env` `FILE_STORE_MODE`, `FILE_STORE_ROOT` (default `.dagster_home/files`) and `FILE_STORE_BUCKET`.
- `api_clients()` → **`feeder_resources()`**, which returns `conex_api_client`, `farmgrid_api_client` and `file_store`.
- **Stub replies:**
  - `getSubscriptionScope` reads `subscription_scope.json[feedNumber]` (or `[]`);
  - `closeWindowRuns` returns one closed window ending at the last window boundary before `endedBefore`, with `recordsLanded: 4` (made up; logged as stub);
  - `closeFetchRun` computes the state from the summary like `state_of`;
  - `landFeedPayload` saves the body to `stub_landing/<n>/<recordKey>.json` (the bytes are already in the local file store).

### `src/feeder/component.py` (rewritten, short)

```python
class FetchRunComponent(dg.Component, dg.Model, dg.Resolvable):
    projection_path: str | None = None
    stopped_schedules: list[int] = []
    def build_defs(self, context):
        handlers = [handler_for(f, f.feed_number in self.stopped_schedules) for f in load_projection(self.projection_path)]
        for h in handlers: h.validate()
        return dg.Definitions.merge(*(h.build_defs() for h in handlers), dg.Definitions(resources=feeder_resources()))
```

`asset_spec`, `result_metadata` and `fetch_run_asset` move into `methods/` (base helpers, plus `api_pull` and `stream_mqtt`).

### `src/feeder/definitions.py`

Only the docstring changes. `stopped_schedules=[1187210808]` stays (MeteoBlue). USGS needs no entry, because it has no schedule.

### `src/feeder/projection.json` (rewritten: 9 feeds, still version 1)

**Every feed** gets `fetchMethod`, `status`, `configScope: "default"`, provider and dataset (slugs from the team's names), and `fetchConfig.scheduleKind`.

**Pull feeds:**
- USNO: `inputs ["centroid"]`; template `…oneday?date={date}&coords={centroid.latitude},{centroid.longitude}&tz={centroid.standard_timezone_offset}&dst={centroid.observes_daylight_saving}`.
- Open-Meteo: `inputs ["centroid"]`; `…?latitude={centroid.latitude}&longitude={centroid.longitude}&current=…&timezone=GMT`.
- MeteoBlue: `inputs ["centroid"]`; `…basic-1h?lat={centroid.latitude}&lon={centroid.longitude}&asl={centroid.elevation_m}`; `query_params` and auth unchanged.
- USGS `usgs.3dep-terrain`:
  - `fetchMethod api_pull`;
  - `requestParams {inputs: ["bbox"], fetcher: "usgs_3dep", resolution_m: 10, layers: {dem: "None", slope: "Slope Degrees", aspect: "Aspect Degrees"}}`;
  - `authProfile none`;
  - `fetchConfig {scheduleKind: "manual", timezone: "UTC", watermark: {strategy: "snapshot"}, timeoutSeconds: 120}`.

**Push feeds** (`requestParams` copied from the seed for reference: broker, topic_filter, landing_route; Dagster reads only `watermark`):
- uMetos 300, nMetos 180, Dragino LSE01: `fetchMethod stream_mqtt`, `scheduleKind continuous`, `watermark {strategy: tumbling_window, window: "PT1H", cursor_field: "time"}`, seed feed numbers.
- Vault farm-profile and field-profile: `fetchMethod manual_input`, `scheduleKind event`, `watermark {strategy: "event"}`, seed feed numbers.

### `configs/development/serviceConfigs/service.yml`

Add under `conexApiServer.endpointsConfig`:

```yaml
getSubscriptionScope: { path: "/api/{version}/feeder/feeds/:feedNumber/subscription-scope", method: "POST", version: "0.0.1" }
closeWindowRuns:      { path: "/api/{version}/feeder/feeds/:feedNumber/window-runs/close",   method: "POST", version: "0.0.1" }
```

`landFeedPayload` stays (only its body changes; see `CONTRACTS.md`).

### `CONTRACTS.md` (new, repo root): for the conex and farmgrid owners to agree on

One section per endpoint (method, path, request JSON, response `content` JSON, errors, idempotency):

| Endpoint | Server | Status |
|---|---|---|
| `getSubscriptionScope` | conex | new: active scope rows of the feed's active farm subscriptions during the window |
| `openFetchRun` | conex | unchanged |
| `closeFetchRun` | conex | body changed: `summary` with counts, `authFailed`, `failedRequests`; conex sets `pending_auth` on farm subscriptions |
| `closeWindowRuns` | conex | new: closes every open window run of the feed that ended before `endedBefore`; idempotent; returns the closed runs. Also asks conex to close the previous window lazily when the route opens the next one, so windows close even if Dagster is down |
| `landFeedPayload` | farmgrid | body changed: `recordId`, `landingUri`, `contentType`, `checksum`, `byteSize`, `payload` nullable; insert-if-absent on `recordId` |
| `getFieldProfiles` | farmgrid | future: `{fieldIds}` → profiles `{fieldId, centroid, bbox, boundary_geojson}`; replaces the `fields/` stand-in |

### Config and docs

- **`.env.example`:** adds `FILE_STORE_MODE=local`, `FILE_STORE_ROOT=` (empty = `.dagster_home/files`) and `FILE_STORE_BUCKET=`.
- **`dagster.yaml`** (and the copy in `.dagster_home/`): `managed_python_loggers` adds `feeder.window_run` and `feeder.fetchers`.
- **`pyproject.toml`:**
  - package data `["projection.json", "subscription_scope.json", "fields/**/*.json", "configs/**/*.yml"]`;
  - optional extra `s3 = ["boto3"]`;
  - **no** new required dependencies.
- **`README.md`, `TEAM_BRIEF.md`:**
  - the fetch-method table (pull / push window / push event, and what Dagster does for each);
  - the subscription scope step;
  - field profiles;
  - land verbatim;
  - "add a fetch method / add a fetcher" (one file plus `@register`);
  - the 9 assets.
- **`CODE_WALKTHROUGH.md`:** rewritten for `methods/`, `fetchers/` and `run_pull`.
- **`CLI_GUIDE.md`:**
  - new job names (`…_close_windows_job`, `usgs_3dep_terrain_job`);
  - check names (`all_fields_landed`, `records_arrived`);
  - experiments: edit `subscription_scope.json`, remove a field's `elevation_m`, look at the TIFFs in `.dagster_home/files/`.

## 4. How it extends

| New need | Change |
|---|---|
| New fetch method (e.g. `ftp_pull`) | `methods/ftp_pull.py` with `@register("ftp_pull")` + import in `methods/__init__.py` (nothing else) |
| New provider-call style (zip, NetCDF, paginated API) | `fetchers/<name>.py` with `@register_fetcher` + import |
| New value a feed needs from a field | add the key to the field profile (farmgrid) + `KNOWN_INPUTS` |
| A feed not looped per field (per station / once per run) | a `for_each` option read in `run_pull` from the scope's `providerEntityKey`, added when the first such feed arrives |
| Fields from farmgrid instead of files | only `load_fields()` changes (→ `getFieldProfiles`) |
| Object store S3 | `.env` `FILE_STORE_MODE=s3` + bucket |

**Not in this change** (later, per §24):
- `DynamicOut` batching and the per-provider rate limiter (needed at thousands of fields);
- the retry child runs;
- the token service;
- the backfill trigger on scope or boundary change (USGS);
- the silence rule over 3 hours (conex run history).

## 5. Verification (no tests, per the earlier instruction)

1. `dg check defs` passes, and `dg list defs` shows:
   - 9 assets, 4 of them pull, 3 push window, and 2 external (`farmgrid-vault.*`);
   - 7 checks (4 `all_fields_landed`, 3 `records_arrived`);
   - 7 jobs;
   - 6 schedules (USGS has none);
   - 3 resources.
2. Pull asset deps show `farmgrid-vault.field-profile` upstream (`dg list defs --json | jq '.assets[] | {key, deps}'`).
3. `dg launch --job usno_sun_moon_one_day_job`: scope gives 3 fields; URLs use the seed centroids; record keys are `<fieldId>:<date>`; there are files under `.dagster_home/files/usno.sun-moon-one-day/<n>/`; the state is `success`.
4. Remove `elevation_m` from one field, then run MeteoBlue (key set): that field is `Skipped`, the other 2 land, and the run is green and `success`. With the key unset, nothing lands → red.
5. `dg launch --job usgs_3dep_terrain_job`: 2 fields (scope filter), each with `dem.tif`/`slope.tif`/`aspect.tif` (`file` reports a TIFF). The landed body has `contentType image/tiff`, `payload null` and `landingUri`.
6. Push: `dg launch --job metos_sensor_grid_current_weather_umetos_300_close_windows_job` logs a `[stub] POST …/window-runs/close`, a table of 1 closed window, and the `records_arrived` check passes.
7. Empty a feed's list in `subscription_scope.json`: the run ends `skipped` and no fetch run is opened.
8. Put a typo in `inputs` or `fetcher` in `projection.json`: `dg check defs` fails, naming the feed. Then revert.
9. Same-tick idempotency: `dagster schedule preview`, or two ticks for the same window, show the same `run_key`.
