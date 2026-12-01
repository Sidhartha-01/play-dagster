# Dagster CLI guide (play-dagster)

A hands-on tour of the `dg` and `dagster` CLIs. Every example uses this project's own assets, jobs and schedules.

---

## 0. Setup (every new terminal)

```bash
cd ~/projects/TrilogyNetworksCodebase/play-dagster
source .venv/bin/activate                   # makes `dg` and `dagster` available
export DAGSTER_HOME=$PWD/.dagster_home      # where runs, logs and schedule state are stored
```

Without `source .venv/bin/activate`, `dg` prints an "active virtual environment does not match" warning. The commands still work.

Two CLIs:
- **`dg`**: the newer, project-aware CLI. It finds `src/feeder/definitions.py` through `pyproject.toml` (`root_module = "feeder"`).
- **`dagster`**: the older, lower-level CLI. You point it at the code with `-m feeder.definitions`.

---

## 1. Definitions: the words you'll see

| Term | What it means | In this project |
|---|---|---|
| **Definitions** | Everything Dagster knows about your code: assets, checks, jobs, schedules, resources. Returned by the `@dg.definitions` function. | `defs()` in `definitions.py` → `FetchRunComponent.build_defs()` |
| **Component** | A reusable class that builds definitions from some input. | `FetchRunComponent`: projection.json → definitions |
| **Asset** | A piece of data that Dagster produces and tracks. | one per dataset, e.g. `usno.sun-moon-one-day` |
| **Asset key** | An asset's unique name. | the dataset name `<provider>.<dataset>` |
| **AssetSpec** | Describes an asset (key, group, kinds, tags, metadata) without the code that builds it. | `asset_spec(feed)` in `component.py` |
| **Materialization** | One successful run of an asset, with the metadata it reported. | fetch run number, state, locations table |
| **Asset check** | A pass/fail test reported about an asset. | `all_locations_landed` (WARN when only some locations landed) |
| **Group** | A folder of assets in the UI. | `fetch_runs` |
| **Kind** | A label for the technology behind an asset, shown as a badge. | `api` |
| **Tag** | A key/value label on an asset or a run. | asset tag `provider=usno`; run tag `feed_number=…` |
| **Op** | The unit of compute that runs inside a job. Every asset is backed by one. | `usno_sun_moon_one_day` |
| **Job** | A selection of assets you can run together, by hand or on a schedule. | `usno_sun_moon_one_day_job` |
| **Run** | One execution of a job (or of an asset selection), with an id and an event log. | what `dg launch` starts |
| **Schedule** | Starts a job on a cron. Its state is RUNNING or STOPPED. | `usno_sun_moon_one_day_schedule`: `0 0 * * *` UTC |
| **Resource** | A shared connection that Dagster passes into assets, by parameter name. | `conex_api_client`, `farmgrid_api_client` |
| **Instance** | Dagster's local storage for runs, event logs and schedule state. | `$DAGSTER_HOME` = `.dagster_home/` (config: `dagster.yaml`) |
| **Daemon** | The background process that ticks schedules. It is started by `dg dev`. | without it, schedules never fire |
| **Code location** | A loaded copy of your definitions that the UI and daemon talk to. | `feeder` |

---

## 2. Look around (read-only)

```bash
dg check defs                       # does the code load? (run this after every edit)
dg list defs                        # everything: assets, checks, jobs, schedules, resources
dg list defs --json                 # same, as JSON
dg list envs                        # which .env variables are set (✓) — values hidden
```

**Only some columns:**
```bash
dg list defs --columns key,kinds,tags,cron
```

**Select assets** with the [asset selection syntax](https://docs.dagster.io/guides/build/assets/asset-selection-syntax). Quote keys that contain `.` or `-`:
```bash
dg list defs --assets 'key:"usno.sun-moon-one-day"'
dg list defs --assets 'key:"open-meteo*"'       # wildcard
dg list defs --assets 'group:fetch_runs'
dg list defs --assets 'kind:api'
dg list defs --assets 'tag:provider=meteoblue'
```

**Only names, with jq:**
```bash
dg list defs --json | jq -r '.jobs[].name'
dg list defs --json | jq '.schedules'
dg list defs --json | jq -r '.asset_checks[].key'
```

**The same with the `dagster` CLI:**
```bash
dagster asset list    -m feeder.definitions
dagster job list      -m feeder.definitions
dagster schedule list -m feeder.definitions      # shows [RUNNING] / [STOPPED]
dagster instance info                             # what's in $DAGSTER_HOME
```

---

## 3. Run things

`.env` has `SERVERS_MODE=stub`, so runs only log the POSTs and save payloads to `.dagster_home/stub_landing/<fetchRunNumber>/`.

**Run a job:**
```bash
dg launch --job usno_sun_moon_one_day_job
dg launch --job open_meteo_current_weather_conditions_job
dg launch --job meteoblue_hourly_weather_forecast_job      # needs METEOBLUE_API_KEY, else every location fails → red
```

**Run an asset directly** (no job needed):
```bash
dg launch --assets usno.sun-moon-one-day
dg launch --assets usno.sun-moon-one-day,open-meteo.current-weather-conditions
```

**Only the interesting log lines:**
```bash
dg launch --job usno_sun_moon_one_day_job 2>&1 | grep -E "opened fetch run|raw payload|\[stub\]|closed fetch run"
```

**Look at what would have landed:**
```bash
ls -t .dagster_home/stub_landing | head -1                         # newest fetch run number
cat .dagster_home/stub_landing/<fetchRunNumber>/46.86_-97.21.json | jq .
```

**Older form with the `dagster` CLI:**
```bash
dagster job execute -m feeder.definitions -j usno_sun_moon_one_day_job
dagster asset materialize -m feeder.definitions --select usno.sun-moon-one-day
```

---

## 4. Runs history

```bash
dagster run list --limit 5          # latest runs: id, job, status
dagster run delete <run_id>         # delete one run and its logs
dagster run wipe                    # ⚠ delete ALL run history
dagster asset wipe --all            # ⚠ forget all asset materializations (asks to confirm)
```

`dg launch` runs show up in the UI too, if `dg dev` uses the same `DAGSTER_HOME`.

---

## 5. Schedules

```bash
dagster schedule list    -m feeder.definitions                                      # state of each
dagster schedule start   -m feeder.definitions meteoblue_hourly_weather_forecast_schedule
dagster schedule stop    -m feeder.definitions open_meteo_current_weather_conditions_schedule
dagster schedule logs    -m feeder.definitions usno_sun_moon_one_day_schedule        # where the tick logs are
```

- A start or stop is saved in `$DAGSTER_HOME`, and it overrides the default (`stopped_schedules` in `definitions.py`).
- Schedules only fire while the **daemon** is running, which means while `dg dev` is up.

---

## 6. The UI

```bash
dg dev --port 3070          # UI + daemon (port 3000 is farmgrid's) → http://localhost:3070
```

| Page | What to try |
|---|---|
| **Assets** | click an asset → **Materialize**; see its metadata and the `all_locations_landed` check |
| **Runs** | open a run → filter the event log by INFO to see `raw payload …` and `[stub] POST …` |
| **Jobs** | see which asset each job runs and its `feed_number` tag |
| **Automation** | turn schedules on/off |
| **Deployment → Resources** | `conex_api_client` / `farmgrid_api_client` config and which assets use them |
| **Deployment → Code locations → Reload** | pick up edits to `projection.json` or the code without restarting |

---

## 7. Experiments to try

1. **Add a location:** add one to a feed in `projection.json`, run `dg check defs`, then `dg launch` that job. There's one more file in `stub_landing/`.
2. **Partial run:** break one location's URL (e.g. remove `standardTimezoneOffset` from a USNO location) and launch it. The run stays green, the check shows ⚠️ WARN, and the locations table shows the error.
3. **Failed run:** launch MeteoBlue with `METEOBLUE_API_KEY` empty. Nothing lands, so the run is red.
4. **Retries against a real server:** set `SERVERS_MODE=real` in `.env` (shell overrides don't work, because `dg` loads `.env` itself) and launch any job. You'll see 3 `ConexApiClient request completed … status=None` attempts, then `Connection refused`. Set it back to `stub` afterwards.
5. **One run per feed:** with `dg dev` up, click **Materialize** on the same asset twice quickly in the UI. The second run waits as *Queued*, because of the `feed_number` concurrency limit in `dagster.yaml`. (`dg launch` runs in your terminal and skips the queue.)

---

## 8. Help for any command

```bash
dg --help
dg launch --help
dagster schedule --help
dagster run list --help
```
