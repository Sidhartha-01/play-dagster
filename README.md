# play-dagster: fetch runs on Dagster

Replaces `farmgrid-api-server/scripts/feeder/runFeeds.ts`. For every feed in the **fetch run projection**, Dagster:
1. opens a conex fetch run;
2. calls the provider once per location;
3. lands each response through farmgrid;
4. closes the fetch run.

It never touches a database. The only server calls are POSTs:

| Server | Endpoint | Purpose |
|---|---|---|
| conex | `POST /api/0.0.1/feeder/fetch-runs` | open a fetch run |
| conex | `POST /api/0.0.1/feeder/fetch-runs/:fetchRunNumber/close` | close it |
| farmgrid | `POST /api/0.0.1/landing-zone/feed-payloads` | land one payload |

These endpoints are configured in `configs/<ENVIRONMENT>/serviceConfigs/service.yml`, following the same pattern as farmgrid-api-server. Two Dagster resources send them: `ConexApiClient` and `FarmgridApiClient`.

`SERVERS_MODE=stub` in `.env` logs these POSTs instead of sending them, and saves each payload to `.dagster_home/stub_landing/`. Use it until the endpoints exist.

## Layout

```
src/feeder/
  definitions.py        start here: loads .env, creates FetchRunComponent
  projection.json       the fetch run projection (v1): every feed, for every provider (feed config only)
  locations.json        where to fetch for, shared by all feeds (kept out of the versioned projection)
  fetch_run.py          one fetch run, in plain Python: run_fetch() (open → fetch + land per location → close)
  fetch_run_helper.py   its helpers: projection models + load_projection, run_window, build_url, call_provider
  component.py          FetchRunComponent: each feed → AssetSpec + asset + check + job + schedule, and the two API-client resources
  resources.py          ConexApiClient + FarmgridApiClient (Dagster resources for our two servers), built from service.yml
  configs/development/serviceConfigs/service.yml   server base URLs, endpoints, retry settings
```

## Setup and run

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
cp .env.example .env                        # ENVIRONMENT, SERVERS_MODE, server URLs, METEOBLUE_API_KEY, DAGSTER_HOME
mkdir -p .dagster_home && cp dagster.yaml .dagster_home/
export PATH=$PWD/.venv/bin:$PATH DAGSTER_HOME=$PWD/.dagster_home
dg check defs
dg dev --port 3070                          # UI + scheduler (port 3000 is farmgrid's)
```

## Add a feed

Add it to `projection.json`, then click **Reload** in the UI.

## Add or change a location

Edit `locations.json`. Every run reads it fresh, so the change applies on the next run.

## What each feed gets

| Feed | Asset | Schedule |
|---|---|---|
| USNO | `usno.sun-moon-one-day` | daily 00:00 UTC |
| Open-Meteo | `open-meteo.current-weather-conditions` | hourly |
| MeteoBlue | `meteoblue.hourly-weather-forecast` | daily 00:00 UTC, **off** by default (paid quota) |

Every asset has an `all_locations_landed` check. It warns when only some locations landed.
