# Plan 1: first design (dict of builders, JSON landing + file manifest)

Superseded by plan2.md (kept for review).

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

## 1. Idea

```
FEED_BUILDERS[feed.run_kind](feed) → Definitions
  "pull"                 → asset + check all_fields_landed + job + schedule (cron)
  "push_tumbling_window" → asset + check records_arrived + close-windows job + schedule (window end + 2 min)
  "push_event"           → external AssetSpec only

pull run:
  scope  = conex.get_subscription_scope(feed, window) → field ids   (the schedule tick also checks: empty → SkipReason)
  fields = load_fields(ids)                            → fields/<f>/field_profile.json {centroid, kml_file}
  per field: inputs = INPUTS[name](field, file_store)  (centroid → profile; boundary → read KML from S3/local → bbox)
             request = FETCHERS[f].plan(feed, inputs, date)      MissingInput → skipped
  open(recordsExpected = planned) → per request: FETCHERS[f].fetch → Fetched(url, payload, files)
             files → file_store.put → URIs added to the JSON payload → farmgrid.land_payload(JSON) → close
```

## 2. File changes

| File | Change |
|---|---|
| `fetch_run_helper.py` | `Feed` gains `fetch_method`, `config_scope`, `status`, and properties `run_kind`, `inputs`, `fetcher`. `FetchConfig.schedule_expr` becomes optional. `load_projection` keeps active non-template feeds. `build_url` and `call_provider` move to `fetchers.py`. `load_locations` and `location_key` are removed. |
| `fields.py` (new) | `load_fields(ids)`; `MissingInput`; `Input(read, source)`; `INPUTS = {"centroid", "boundary"}`. `boundary` reads the KML through `file_store.read_text`, parses `<coordinates>` with `xml.etree`, and returns `{geojson, bbox}`. |
| `fetchers.py` (new) | `Fetched(url, payload, files)`; `Fetcher(plan, fetch)` NamedTuple; `FETCHERS = {"http_json", "usgs_3dep"}`. http_json renders `{centroid.latitude}`-style placeholders and makes one GET for JSON. usgs_3dep takes the bbox and writes one TIFF per layer to a temp dir. |
| `fetch_run.py` | `run_fetch`: scope → fields → plan → open → fetch, store files, land → close. Record key `<fieldId>:<date>`. |
| `window_run.py` (new) | `close_windows(feed, conex)` → `conex.close_window_runs(feed, ended_before=now-2min)`. |
| `component.py` | `FEED_BUILDERS` dict of three functions; the pull schedule is an `@dg.schedule` with a `conex_api_client` param that returns `SkipReason` when the scope is empty. Asset deps come from `INPUTS[...].source` (`farmgrid-vault.field-profile`). |
| `resources.py` | Conex adds `get_subscription_scope` and `close_window_runs`. New `FileStore(mode, root, bucket)` with `read_text` and `put`. `api_clients()` → `feeder_resources()`. Stub replies for the new endpoints. |
| `service.yml` | adds `getSubscriptionScope` and `closeWindowRuns`. |
| `projection.json` | every feed gets `fetchMethod`, `status`, `configScope`; weather feeds get `inputs: ["centroid"]` and namespaced templates; adds USGS (monthly cron, stopped) and the 5 push feeds. |
| `fields/{north-quarter,south-section,west-forty}/field_profile.json` + `boundary.kml` (new) | seed centroids; KML squares as stand-ins. |
| `subscription_scope.json` (new) | stub scope per feed number. |
| `locations.json` | deleted. |
| `.env.example`, `dagster.yaml`, `pyproject.toml`, docs | new env vars, loggers, package data, docs. |

## 3. Why Plan 2 replaces it

- **Two landing paths** (JSON in the payload vs TIFFs plus a manifest) go against §24.7 "land verbatim".
- **The orchestrator does geometry:** it reads the KML from S3 and computes the bbox on every run.
- **USGS terrain on a monthly cron:** terrain changes when a boundary changes, not on a calendar.
- **No idempotency:** no run key, no request de-duplication, no deterministic record id.
- **401/403 is treated as an ordinary failure.** It should be `pending_auth` (§24.7).
- **A scope call in every schedule tick** adds network I/O to schedule evaluation for little gain.
- **A plain dict of functions** scatters several operations per fetch method (validate, build defs, …) across tables.

---
