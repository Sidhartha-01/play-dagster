# Code walkthrough

There are 5 Python files, 2 JSON files (`projection.json`, `locations.json`) and 1 config yaml. This walkthrough follows one example:

> **Example:** you click **Materialize** on `usno.sun-moon-one-day` on 2026-12-01 (`SERVERS_MODE=stub`).

```
definitions.py  ──creates──►  FetchRunComponent (component.py)
                                │ reads projection.json
                                │ per feed: AssetSpec + asset + check + job + schedule
                                │ + resources: api_clients() from service.yml (resources.py)
                                ▼
           (run starts) asset ──calls──► run_fetch(..., conex_api_client, farmgrid_api_client) (fetch_run.py)
```

---

## 1. `definitions.py`: the starting point

```python
load_dotenv(.../".env")                     # ENVIRONMENT, SERVERS_MODE, server URLs, METEOBLUE_API_KEY

fetch_runs = FetchRunComponent(
    stopped_schedules=[1187210808],         # MeteoBlue starts OFF: every run uses the paid quota
)

@dg.definitions
def defs():
    return fetch_runs.build_defs(context=None)
```

It loads `.env`, creates the one component in plain Python, and returns everything the component builds. That includes the two API-client resources, which `api_clients()` in `resources.py` creates from `service.yml`.

### `service.yml`: how we call our servers

This is the same shape as farmgrid-api-server's `conexApiServer` section. There is one section per server:

```yaml
conexApiServer:
  baseUrl: "${CONEX_API_SERVER_URL}"
  mode: "${SERVERS_MODE}"                                       # stub | real
  defaults: { timeoutMs: 30000, maxAttempts: 3, backoffMs: 1000, retryable: true }
  endpointsConfig:
    openFetchRun:  { path: "/api/{version}/feeder/fetch-runs",                       method: "POST", version: "0.0.1" }
    closeFetchRun: { path: "/api/{version}/feeder/fetch-runs/:fetchRunNumber/close", method: "POST", version: "0.0.1" }
farmgridApiServer:
  ...
    landFeedPayload: { path: "/api/{version}/landing-zone/feed-payloads", method: "POST", version: "0.0.1" }
```

## 2. `projection.json`: what to fetch

All feeds, for all providers. The USNO entry, shortened:

```json
{
  "feedNumber": 4113769851,
  "feedSlug": "usno.sun-moon-one-day",
  "provider": { "slug": "usno" },
  "dataset": { "slug": "sun-moon-one-day" },
  "requestParams": { "base_url_template": "https://aa.usno.navy.mil/api/rstt/oneday?date={date}&coords={latitude},{longitude}&tz={standardTimezoneOffset}&dst={observesDaylightSaving}" },
  "authProfile": { "authType": "none" },
  "fetchConfig": { "scheduleExpr": "0 0 * * *", "timezone": "UTC", "watermark": { "strategy": "date_window", "date_window_days": 1 }, "timeoutSeconds": 600 }
}
```

- **Dataset name** = `<provider slug>.<dataset slug>`, e.g. `usno.sun-moon-one-day`, `open-meteo.current-weather-conditions`, `meteoblue.hourly-weather-forecast` (`feed.dataset_name`). It is the only name used:
  - **asset key:** exactly the dataset name;
  - **job / schedule names:** the same name with `.` and `-` turned into `_` (Dagster only allows letters, digits and `_` there), e.g. `usno_sun_moon_one_day_job`;
  - **`feedSlug`:** the same value.
- **`{date}`**: filled at run time. All other `{placeholders}` come from `locations.json`.

### `locations.json`: where to fetch for (kept out of the projection)

The projection is versioned. If the locations lived inside it, every new or moved field would need a new projection version. So they're kept in a separate file that **every feed shares**:

```json
{
  "locations": [
    { "latitude": 46.86, "longitude": -97.21, "centerLatitude": 46.86, "centerLongitude": -97.21,
      "elevationMeters": 285, "standardTimezoneOffset": -6, "observesDaylightSaving": true },
    …
  ]
}
```

- **What each location holds:** every value that any feed's URL template needs. Each feed uses only its own placeholders: USNO takes `latitude`, `longitude`, `standardTimezoneOffset` and `observesDaylightSaving`; MeteoBlue takes `centerLatitude`, `centerLongitude` and `elevationMeters`.
- **How a location is identified:** by its coordinates, e.g. `46.86,-97.21`.
- **When it's read:** at the start of **every fetch run** (`load_locations()`), so an edit applies on the next run, with no reload.
- **Ideally:** farmgrid will serve these from its fields. The values here are made up, as a stand-in until then.

## 3. `component.py`: each feed becomes Dagster objects

When the code loads, `FetchRunComponent.build_defs()` loops over the projection. For each feed it builds:

| Piece | Function | USNO example |
|---|---|---|
| **AssetSpec** (what the asset is) | `asset_spec(feed)` | key `usno.sun-moon-one-day` (the dataset name), group `fetch_runs`, kind `api` |
| **Asset + check** | `fetch_run_asset(feed, spec)` | `@dg.multi_asset(specs=[spec], check_specs=[all_locations_landed])` |
| **Job** | `dg.define_asset_job` | `usno_sun_moon_one_day_job` (tag `feed_number`: one run per feed at a time) |
| **Schedule** | `dg.ScheduleDefinition` | `0 0 * * *` UTC, RUNNING |
| **Resources** (once, for all feeds) | `api_clients()` in `resources.py` | `conex_api_client`, `farmgrid_api_client`: Dagster passes each one to the asset parameter with the same name |

When the asset runs:

```python
trigger = "schedule" if context.run.tags.get("dagster/schedule_name") else "manual"
result = run_fetch(feed, context.run.run_id, trigger,
                   conex_api_client, farmgrid_api_client, context.log) # ← all the work
if result["state"] == "failed": raise dg.Failure(...)                    # nothing landed → red
yield dg.MaterializeResult(metadata=...)                                 # fetch run number, state, locations table
yield dg.AssetCheckResult(check_name="all_locations_landed", passed=result["state"] == "success", severity=WARN)
```

## 4. `fetch_run.py` + `fetch_run_helper.py`: one fetch run, top to bottom

`fetch_run.py` has only `run_fetch()`, the steps below. Everything it calls (`run_window`, `build_url`, `call_provider`, `location_key`, and the projection models with `load_projection`) is in `fetch_run_helper.py`.

### `run_window(feed, now)`: what "now" means

| Feed | Strategy | Window at 2026-12-01 13:27 UTC | `{date}` |
|---|---|---|---|
| USNO | `date_window` | 2026-12-01 00:00 → +1 day | 2026-12-01 |
| MeteoBlue | `query_window` | 2026-12-01 00:00 → +7 days | 2026-12-01 |
| Open-Meteo | `snapshot` | 13:00 → 14:00 | 2026-12-01 |

### `run_fetch(feed, run_id, trigger, conex_api_client, farmgrid_api_client)`: the steps

**0. Read the locations** from `locations.json` (`load_locations()`).

**1. Open the fetch run** with `conex_api_client.open_fetch_run` (endpoint `openFetchRun`), with `recordsExpected` = the number of locations:
```
[stub] POST /api/0.0.1/feeder/fetch-runs {"feedNumber": 4113769851, "trigger": "manual", "recordsExpected": 3, ...}
→ fetchRunNumber 3845157810
```

**2. For each location:**
- `build_url` fills the template:
  ```
  https://aa.usno.navy.mil/api/rstt/oneday?date=2026-12-01&coords=46.86,-97.21&tz=-6&dst=true
  ```
  For MeteoBlue, the API key is added after `safe_url` is taken. Only `safe_url` is ever stored or logged.
- `call_provider` makes one GET, with no retry.
- `farmgrid_api_client.land_payload` POSTs to farmgrid (endpoint `landFeedPayload`):
  ```
  [stub] POST /api/0.0.1/landing-zone/feed-payloads {"fetchRunNumber": 3845157810, "sourceRecordKey": "46.86,-97.21:2026-12-01", ...}
  → saved .dagster_home/stub_landing/3845157810/46.86_-97.21.json
  ```
- If any of these fails, that location is added to `failures` and the loop moves on to the next location.

**3. Close the fetch run** with `conex_api_client.close_fetch_run` (endpoint `closeFetchRun`). This always runs, inside `finally`:
```
[stub] POST /api/0.0.1/feeder/fetch-runs/3845157810/close {"unlandedFailures": []}
→ state success
```

### `resources.py`: the only way we talk to our servers

`ConexApiClient` and `FarmgridApiClient` share `send_configured_request(endpoint_key, body, path_params)`. It is a Python port of farmgrid-api-server's `ConexApiClient.sendConfiguredRequest`:
1. It looks up the endpoint key in `service.yml`. A missing key is a clear error; no URL is ever hardcoded.
2. It fills in `{version}` and `:fetchRunNumber`, then joins the path onto `baseUrl`.
3. What it does next depends on `mode`:

| `mode` | What happens |
|---|---|
| `stub` | Logs `[stub] POST <path> <body>` and returns a fake reply. It makes up the fetch run number, saves each payload to disk, and computes the close state the way conex will. |
| `real` | Sends the request. When the endpoint is `retryable`, it retries up to `maxAttempts` times on no connection or 408/429/502/503/504, with exponential backoff plus jitter. It logs `ConexApiClient request completed: openFetchRun status=… durationMs=… attempt=1/3` for each attempt. Any other status ≥ 400 fails straight away. |

## 5. Outcomes

| What happened | Fetch run state | Dagster run | Check |
|---|---|---|---|
| all 3 locations landed | `success` | ✅ green | passed |
| 2 landed, 1 failed (e.g. provider HTTP 500) | `partial` | ✅ green | ⚠️ WARN |
| none landed (e.g. MeteoBlue key missing) | `failed` | ❌ red | — |

## 6. Common changes

| I want to… | Edit |
|---|---|
| add a feed, or change a URL or schedule | `projection.json`, then click **Reload** |
| add, remove or move a location | `locations.json`: applies on the next run, no reload |
| turn a schedule off by default | `stopped_schedules` in `definitions.py` |
| switch to the real servers | `.env`: `SERVERS_MODE=real` |
| change a server URL | `.env`: `CONEX_API_SERVER_URL` / `FARMGRID_API_SERVER_URL` |
| change an endpoint path, version, timeout or retries | `configs/<ENVIRONMENT>/serviceConfigs/service.yml` |
| add a staging / production config | copy `configs/development/` to `configs/staging/` and set `ENVIRONMENT=staging` |
