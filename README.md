# play-dagster: fetch runs on Dagster

Replaces `farmgrid-api-server/scripts/feeder/runFeeds.ts`. For each feed in the **fetch run projection**, a fetch run:
1. opens a conex fetch run;
2. calls the provider once per field;
3. POSTs each response to farmgrid, which writes the conex fetch record and `landing_zone.feed_payloads`;
4. closes the fetch run.

No database access. The only server calls are POSTs:

| Server | Endpoint | Purpose |
|---|---|---|
| conex-api-server | `POST /api/0.0.1/feeder/fetch-runs` | open a fetch run |
| conex-api-server | `POST /api/0.0.1/feeder/fetch-runs/:fetchRunNumber/close` | close it (conex computes totals and state) |
| farmgrid-api-server | `POST /api/0.0.1/landing-zone/feed-payloads` | land one payload |

## Fetch run projection

[`projections/fetch_run_projection.v1.json`](src/farmgrid_feeder/projections/fetch_run_projection.v1.json) is a versioned JSON file with everything every feed needs, for all providers:
- provider and dataset
- request template
- auth profile
- fetch config (cron, timezone, watermark)
- landing target
- the fields to fetch

Today it's a hand-written stub. Later conex publishes it in the same versioned shape.

## Layout

```
src/farmgrid_feeder/
  definitions.py          loads .env, then everything in defs/
  config.py               reads configs/<ENVIRONMENT>.yml
  configs/development.yml server URLs + POST paths, retries
  models.py               all data shapes (projection, fetch run, results)
  errors.py
  projections/            the projection stub + its loader (version check)
  gateways/               conex (open/close fetch run), farmgrid (land payload), providers, http client
  services/               fetch_run_service (the whole run), config_check, request_builder, watermark
  resources.py            FetchRunResource: builds the service from config
  components/             FetchRunComponent (one per feed) + the asset it builds
  defs/                   resources.py + fetch_runs/<feed>/defs.yaml (one component instance per feed)
```

## Setup and run

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
cp .env.example .env                       # server URLs, METEOBLUE_API_KEY, DAGSTER_HOME
mkdir -p .dagster_home && cp dagster.yaml .dagster_home/
export PATH=$PWD/.venv/bin:$PATH
dg check defs && dg list defs
dg dev                                     # UI + daemon (the daemon runs the schedules)
```

## Add a feed

1. Add the feed to the projection.
2. Add `defs/fetch_runs/<name>/defs.yaml` with its `feed_number`.
3. Reload.

## Behaviour

- **Partitions:** daily for USNO and MeteoBlue, hourly for Open-Meteo. Schedules fetch the **current** day or hour.
- **Backfills:** USNO can be backfilled. MeteoBlue and Open-Meteo only accept the current partition.
- **MeteoBlue:** its schedule is `STOPPED`, because every run uses the paid quota.
- **Retries:** provider calls are never retried. Calls to our servers are retried 3 times, 1 s apart, on 5xx and connection errors.
