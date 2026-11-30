# Code walkthrough: how a fetch run works

This file follows the code from the moment Dagster starts to the moment a payload lands. It uses one real example throughout:

> **Example:** the USNO feed (`4113769851`) runs for **2026-11-30** for its 3 fields.

---

## 1. The big picture

```
 fetch_run_projection.v1.json        what to fetch (feeds, URLs, auth, schedule, fields)
            │
            ▼
 defs/fetch_runs/*/defs.yaml         which feeds Dagster should run
            │
            ▼
 FetchRunComponent                   turns each feed into an asset, job and schedule
            │
            ▼  (a run starts: by schedule or by clicking Materialize)
 fetch run asset                     thin wrapper: reads context, calls the service
            │
            ▼
 FetchRunService.run()               does the actual work:
    1. config check
    2. work out the time window
    3. POST conex: open fetch run
    4. for each field: GET provider → POST farmgrid (land payload)
    5. POST conex: close fetch run
```

---

## 2. Starting point: Dagster loads the project

### 2.1 `definitions.py`

```python
load_dotenv(PROJECT_ROOT / ".env")

@dg.definitions
def defs():
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)
```

`dg dev` runs this first. It does two things:
1. **Loads `.env`.** That's where the server URLs and the MeteoBlue key live.
2. **Loads the `defs/` folder.** Dagster scans it and picks up:
   - `defs/resources.py`, which registers the `fetch_run` resource;
   - each `defs/fetch_runs/<feed>/defs.yaml`, one component instance per feed.

### 2.2 A feed's yaml file

`defs/fetch_runs/usno_rstt_oneday/defs.yaml`:

```yaml
type: farmgrid_feeder.components.fetch_run_component.FetchRunComponent
attributes:
  feed_number: 4113769851        # which feed in the projection
  partition_start: "2026-11-30"  # first day that can be run
  schedule_status: RUNNING       # the schedule is on
```

It says: "build a `FetchRunComponent` for feed `4113769851`". Nothing else about the feed is here. Everything else comes from the projection.

---

## 3. The fetch run projection (what to fetch)

`projections/fetch_run_projection.v1.json` is one file with **every feed for every provider**. The USNO entry, shortened:

```json
{
  "feedNumber": 4113769851,
  "feedSlug": "usno/rstt-oneday",
  "provider": { "slug": "usno" },
  "requestParams": {
    "base_url_template": "https://aa.usno.navy.mil/api/rstt/oneday?date={date}&coords={latitude},{longitude}&tz={standardTimezoneOffset}&dst={observesDaylightSaving}",
    "identity": ["fieldId", "latitude", "longitude", "standardTimezoneOffset", "observesDaylightSaving"],
    "iterate": "field"
  },
  "authProfile": { "authType": "none" },
  "fetchConfig": {
    "scheduleKind": "cron", "scheduleExpr": "0 0 * * *", "timezone": "UTC",
    "watermark": { "strategy": "date_window", "date_window_days": 1 },
    "timeoutSeconds": 600
  },
  "landingTarget": { "table": "landing_zone.feed_payloads" },
  "fields": [
    { "fieldId": "eeeeeeee-…-0001", "latitude": 46.86, "longitude": -97.21, "standardTimezoneOffset": -6, "observesDaylightSaving": true },
    { "fieldId": "eeeeeeee-…-0002", … },
    { "fieldId": "eeeeeeee-…-0003", … }
  ]
}
```

How to read it:
- **`base_url_template`**: the provider URL, with `{placeholders}` to fill in.
- **`fields`**: one entry per field. Each entry holds the values for those placeholders.
- **`fetchConfig`**: when to run (`0 0 * * *` = midnight UTC) and how to pick the time window (`date_window`).

`projections/fetch_run_projection.py` reads this file into Python objects (`FetchRunProjection` in `models.py`). It rejects versions it doesn't know. Today the file is a stub; later conex will publish it in the same shape.

---

## 4. `FetchRunComponent`: one feed becomes Dagster objects

File: `components/fetch_run_component.py`. Dagster calls `build_defs()` once per yaml file:

```python
feed = load_fetch_run_projection(...).feed(self.feed_number)   # find USNO in the projection
check = check_feed(feed, env={})                               # is the config usable?
strategy = get_strategy(feed.fetch_config.watermark)           # date_window
asset = build_fetch_run_asset(feed, strategy, ...)             # 1. the asset
job = dg.define_asset_job("fetch_run_usno_rstt_oneday_job", …) # 2. the job
schedule = self._schedule(feed, strategy, job, …)              # 3. the schedule
```

For USNO this builds:

| Dagster object | Name | What it is |
|---|---|---|
| Asset | `landing/usno/rstt_oneday` | the data being landed, with one partition per day |
| 2 asset checks | `fetch_run_records_complete`, `fetch_run_landing_target` | warnings shown after each run |
| Job | `fetch_run_usno_rstt_oneday_job` | what the schedule launches |
| Schedule | `fetch_run_usno_rstt_oneday_schedule` | `0 0 * * *` UTC |

**The schedule picks today, not yesterday.** At 2026-11-30 00:00 UTC the tick asks for partition **`2026-11-30`**:

```python
partition_key = strategy.partition_key_for(context.scheduled_execution_time, tz)   # "2026-11-30"
return dg.RunRequest(run_key=f"{feed.feed_number}:{partition_key}", partition_key=partition_key)
```

Dagster's built-in partitioned schedules would ask for yesterday instead.

---

## 5. The asset: a thin wrapper

File: `components/fetch_run_asset.py`. When a run starts, Dagster calls `_fetch_run(context, config, fetch_run)`.

```python
trigger, parent = resolve_trigger(context.run.tags, context.retry_number, context.run.run_id)
current = fetch_run.projection().feed(feed_number)          # re-read the projection
report = fetch_run.fetch_run_service().run(
    current,
    partition_key=context.partition_key,                    # "2026-11-30"
    trigger=trigger,                                        # "schedule"
    correlation_id=context.run.run_id,                      # Dagster run id → conex correlation_id
    attempt=context.retry_number + 1, ...)
```

Step by step:
1. **`resolve_trigger`** turns run tags into a conex trigger:

   | How the run started | Trigger sent to conex |
   |---|---|
   | schedule tick | `schedule` |
   | **Materialize** button | `manual` |
   | backfill | `backfill` |
   | re-execute or retry | `retry` |

2. **`fetch_run`** is the `FetchRunResource` from `resources.py`. It reads `configs/development.yml` and builds the service along with its 3 gateways (conex, farmgrid, provider).
3. **The result:**
   - The service returns a **report**. The asset turns it into **metadata** (a per-field table) and **check results**.
   - If nothing landed, the asset raises `dg.Failure`, so the run shows red.

The asset has no business logic. All the work is in the service.

---

## 6. `FetchRunService.run()`: the actual work

File: `services/fetch_run_service.py`. It has no Dagster code, so it's plain Python that's easy to read.

### Step 1: config check (`services/config_check.py`)

```python
check = check_feed(feed)      # fail → stop here, no fetch run is opened
```

The check covers:
- the feed is active and `api_pull`;
- the cron expression is valid;
- the timezone is real;
- the dataset allows this method (I2) and has auth if it needs it (I3);
- the auth params are right and the secret is set;
- every `{placeholder}` is in the template's `identity` list or is `{date}`;
- the watermark strategy is one we know.

If the landing target isn't `feed_payloads`, that's only a warning.

**Example:** USNO passes.

### Step 2: work out the time window (`services/watermark.py`)

```python
strategy = get_strategy(feed.fetch_config.watermark)          # date_window
strategy.assert_allowed("2026-11-30", now, "UTC")             # can this day be fetched?
window = strategy.window("2026-11-30", "UTC", watermark)
# window.start = 1795996800 (2026-11-30 00:00 UTC)
# window.end   = 1796083200 (+1 day)
# window.runtime = {"date": "2026-11-30"}   ← fills {date} in the URL
```

The three strategies:

| Strategy | Feed | Partition | Past dates allowed? |
|---|---|---|---|
| `date_window` | USNO | daily | ✅ yes (backfill works) |
| `query_window` | MeteoBlue | daily | ❌ only today (it's a forecast) |
| `snapshot` | Open-Meteo | hourly | ❌ only the current hour |

### Step 3: open the fetch run (`gateways/conex_gateway.py`)

```http
POST http://localhost:3001/api/0.0.1/feeder/fetch-runs
{ "feedNumber": 4113769851, "trigger": "schedule",
  "watermarkStartAt": 1795996800, "watermarkEndAt": 1796083200,
  "recordsExpected": 3, "correlationId": "<dagster run id>", "attempt": 1, "parentCorrelationId": null }
```

Conex replies with `fetchRunNumber`, e.g. `5129934410`.

> **Today this is where it stops:** the endpoint doesn't exist yet, so you get `conex openFetchRun: no response (ConnectError)` after 3 tries.

### Step 4: for each field, call the provider, then land the payload

**4a. Build the URL** (`services/request_builder.py`). The placeholders are filled from `window.runtime` and the field:

```
template: …/oneday?date={date}&coords={latitude},{longitude}&tz={standardTimezoneOffset}&dst={observesDaylightSaving}
field 1:  latitude 46.86, longitude -97.21, tz -6, dst true
result:   https://aa.usno.navy.mil/api/rstt/oneday?date=2026-11-30&coords=46.86,-97.21&tz=-6&dst=true
```

For MeteoBlue, the API key is added **after** a copy called `redacted_url` is saved. Only that key-free copy is ever stored or logged.

**4b. Call the provider** (`gateways/provider_gateway.py`). This is a single GET with **no retry**. A 401/403, another error status, a timeout, invalid JSON or an empty body all count as a failure for that field.

**4c. Land the payload** (`gateways/farmgrid_gateway.py`):

```http
POST http://localhost:3000/api/0.0.1/landing-zone/feed-payloads
{ "fetchRunNumber": 5129934410,
  "sourceRecordKey": "eeeeeeee-…-0001:2026-11-30",
  "fieldId": "eeeeeeee-…-0001",
  "requestParams": { "url": "<redacted url>", "partition": "2026-11-30", "identity": { … } },
  "payload": { …USNO response… } }
```

Farmgrid writes the conex `fetch_record` and the `landing_zone.feed_payloads` row. On a 5xx or a connection error, this POST is retried 3 times, 1 s apart.

**What one field's failure does:** it's recorded, and the loop moves on to the next field. One bad field never stops the others.

### Step 5: close the fetch run (always runs, in `finally`)

```http
POST http://localhost:3001/api/0.0.1/feeder/fetch-runs/5129934410/close
{ "unlandedFailures": [ { "key": "eeeeeeee-…-0002:2026-11-30", "error": "provider returned HTTP 500" } ] }
```

Conex counts the landed records and picks the state:

| Result | State | Dagster run |
|---|---|---|
| all 3 landed | `success` | ✅ green |
| 2 landed, 1 failed | `partial` | ✅ green, `fetch_run_records_complete` check **WARN** |
| 0 landed | `failed` | ❌ red (`dg.Failure`) |

---

## 7. What you see in the UI after a run

On the asset `landing/usno/rstt_oneday`, partition `2026-11-30`:
- `fetch_run_number`: 5129934410
- `fetch_run_state`: success
- `records_landed`: 3, `records_failed`: 0
- `fields`: a table with one row per field: live / landed / operation / feed_payload_number / issue
- `redacted_urls`: the 3 URLs that were called (no keys)
- two checks:
  - `fetch_run_records_complete` ✅
  - `fetch_run_landing_target` ✅

---

## 8. File map: who does what

| File | Job |
|---|---|
| `definitions.py` | starting point: loads `.env` and `defs/` |
| `defs/resources.py` | registers `FetchRunResource` as `fetch_run` |
| `defs/fetch_runs/*/defs.yaml` | one feed each: which feed, start date, schedule on or off |
| `projections/fetch_run_projection.v1.json` | all feed info for all providers (the stub) |
| `projections/fetch_run_projection.py` | loads the projection and checks its version |
| `models.py` | every data shape (projection, fetch run, results) |
| `config.py` + `configs/development.yml` | server URLs, POST paths, retries |
| `resources.py` | builds the service and gateways from config |
| `components/fetch_run_component.py` | feed → asset + job + schedule |
| `components/fetch_run_asset.py` | the asset: calls the service, shows metadata and checks |
| `services/fetch_run_service.py` | **the fetch run itself** (steps 1–5) |
| `services/config_check.py` | is the feed config usable? |
| `services/watermark.py` | partitions, time window, backfill rule |
| `services/request_builder.py` | builds the provider URL, adds auth, finds the secret |
| `gateways/conex_gateway.py` | POST open / close fetch run |
| `gateways/farmgrid_gateway.py` | POST feed payload |
| `gateways/provider_gateway.py` | GET the provider |
| `gateways/http_client.py` | POST with retries for our servers |
| `errors.py` | error types |

---

## 9. Common changes

| I want to… | Change |
|---|---|
| add a feed | add it to the projection and add `defs/fetch_runs/<name>/defs.yaml` |
| change a URL, schedule or field | edit the projection, then reload in the UI |
| turn a schedule on or off | `schedule_status` in that feed's yaml (or toggle it in the UI) |
| point at other servers | `.env` (`CONEX_API_BASE_URL`, `FARMGRID_API_BASE_URL`) |
| change an endpoint path or retries | `configs/development.yml` |
| support a new auth type | `services/request_builder.py` (`check_auth_params` + `build_request`) |
| support a new watermark strategy | add one line to `STRATEGIES` in `services/watermark.py` |
