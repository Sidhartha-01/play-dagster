# Code walkthrough

There are 3 Python files and 1 JSON file. This walkthrough follows one example:

> **Example:** you click **Materialize** on `landing/usno/rstt_oneday` on 2026-12-01 (`SERVERS_MODE=stub`).

```
definitions.py  ──loads──►  defs/fetch_runs/defs.yaml  ──is a──►  FetchRunComponent (component.py)
                                                                    │ reads projection.json
                                                                    │ per feed: AssetSpec + asset + check + job + schedule
                                                                    ▼
                                         (run starts) asset ──calls──► run_fetch() (fetch_run.py)
```

---

## 1. `definitions.py`: the starting point

```python
load_dotenv(.../".env")                                     # SERVERS_MODE, server URLs, METEOBLUE_API_KEY

@dg.definitions
def defs():
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
```

It loads `.env`, then lets Dagster load the `defs/` folder.

## 2. `defs/fetch_runs/defs.yaml`: the one component instance

```yaml
type: feeder.component.FetchRunComponent
attributes:
  stopped_schedules: [1187210808]      # MeteoBlue's schedule starts OFF
```

## 3. `projection.json`: what to fetch

All feeds, for all providers. The USNO entry, shortened:

```json
{
  "feedNumber": 4113769851,
  "feedSlug": "usno/rstt-oneday",
  "provider": { "slug": "usno" },
  "requestParams": { "base_url_template": "https://aa.usno.navy.mil/api/rstt/oneday?date={date}&coords={latitude},{longitude}&tz={standardTimezoneOffset}&dst={observesDaylightSaving}" },
  "authProfile": { "authType": "none" },
  "fetchConfig": { "scheduleExpr": "0 0 * * *", "timezone": "UTC", "watermark": { "strategy": "date_window", "date_window_days": 1 }, "timeoutSeconds": 600 },
  "locations": [
    { "latitude": 46.86, "longitude": -97.21, "standardTimezoneOffset": -6, "observesDaylightSaving": true },
    { "latitude": 46.88, "longitude": -97.25, … },
    { "latitude": 46.84, "longitude": -97.18, … }
  ]
}
```

- **`locations`**: the values that fill the `{placeholders}` in the URL. Each location is identified by its coordinates, e.g. `46.86,-97.21`.
- **`{date}`**: filled at run time.

## 4. `component.py`: each feed becomes Dagster objects

When the code loads, `FetchRunComponent.build_defs()` loops over the projection. For each feed it builds:

| Piece | Function | USNO example |
|---|---|---|
| **AssetSpec** (what the asset is) | `asset_spec(feed)` | key `landing/usno/rstt_oneday`, group `fetch_runs`, kind `api` |
| **Asset + check** | `fetch_run_asset(feed, spec)` | `@dg.multi_asset(specs=[spec], check_specs=[all_locations_landed])` |
| **Job** | `dg.define_asset_job` | `fetch_run_usno_rstt_oneday_job` (tag `feed_number`: one run per feed at a time) |
| **Schedule** | `dg.ScheduleDefinition` | `0 0 * * *` UTC, RUNNING |

When the asset runs:

```python
trigger = "schedule" if context.run.tags.get("dagster/schedule_name") else "manual"
result = run_fetch(feed, context.run.run_id, trigger, context.log)      # ← all the work
if result["state"] == "failed": raise dg.Failure(...)                    # nothing landed → red
yield dg.MaterializeResult(metadata=...)                                 # fetch run number, state, locations table
yield dg.AssetCheckResult(check_name="all_locations_landed", passed=result["state"] == "success", severity=WARN)
```

## 5. `fetch_run.py`: one fetch run, top to bottom

### `run_window(feed, now)`: what "now" means

| Feed | Strategy | Window at 2026-12-01 13:27 UTC | `{date}` |
|---|---|---|---|
| USNO | `date_window` | 2026-12-01 00:00 → +1 day | 2026-12-01 |
| MeteoBlue | `query_window` | 2026-12-01 00:00 → +7 days | 2026-12-01 |
| Open-Meteo | `snapshot` | 13:00 → 14:00 | 2026-12-01 |

### `run_fetch(feed, run_id, trigger)`: the steps

**1. Open the fetch run** with `open_fetch_run` (a POST to conex):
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
- `land_payload` POSTs to farmgrid:
  ```
  [stub] POST /api/0.0.1/landing-zone/feed-payloads {"fetchRunNumber": 3845157810, "sourceRecordKey": "46.86,-97.21:2026-12-01", ...}
  → saved .dagster_home/stub_landing/3845157810/46.86_-97.21.json
  ```
- If any of these fails, that location is added to `failures` and the loop moves on to the next location.

**3. Close the fetch run** with `close_fetch_run` (a POST to conex). This always runs, inside `finally`:
```
[stub] POST /api/0.0.1/feeder/fetch-runs/3845157810/close {"unlandedFailures": []}
→ state success
```

### `post()`: the only way we talk to our servers

| `.env` | What `post()` does |
|---|---|
| `SERVERS_MODE=stub` | logs the body and returns a fake reply. It makes up the fetch run number, saves each payload to disk, and computes the close state the way conex will. |
| `SERVERS_MODE=real` | sends a real POST, retrying 3 times, 1 s apart, on a 5xx or no connection. |

## 6. Outcomes

| What happened | Fetch run state | Dagster run | Check |
|---|---|---|---|
| all 3 locations landed | `success` | ✅ green | passed |
| 2 landed, 1 failed (e.g. provider HTTP 500) | `partial` | ✅ green | ⚠️ WARN |
| none landed (e.g. MeteoBlue key missing) | `failed` | ❌ red | — |

## 7. Common changes

| I want to… | Edit |
|---|---|
| add a feed, or change a URL, schedule or location | `projection.json`, then click **Reload** |
| turn a schedule off by default | `stopped_schedules` in `defs/fetch_runs/defs.yaml` |
| switch to the real servers | `.env`: `SERVERS_MODE=real` |
| change an endpoint path | `open_fetch_run` / `land_payload` / `close_fetch_run` in `fetch_run.py` |
