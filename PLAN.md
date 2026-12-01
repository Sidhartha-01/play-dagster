# Fetch Runs on Dagster: Detailed Implementation Plan (v3)

> **v5 (2026-12-01). The current code; overrides everything below:**
> - **Package and files:** the package is `feeder` with 3 files (`fetch_run.py`, `component.py`, `definitions.py`), plus `projection.json` and one `defs/fetch_runs/defs.yaml`. See README.md and CODE_WALKTHROUGH.md.
> - **Locations:** the projection's per-feed `fields` are now `locations`, with no field ids. Records are keyed by coordinates (`sourceRecordKey` = `"46.86,-97.21:2026-12-01"`), and no `fieldId` is sent to farmgrid.
> - **One component, no partitions:** a single `FetchRunComponent` builds an AssetSpec, asset, `all_locations_landed` check, job and schedule per feed. Every run fetches "now". There are no resources, design-pattern layers or tests.
> - **Stub mode:** `SERVERS_MODE=stub` logs the POSTs and saves payloads to `.dagster_home/stub_landing/` until the endpoints exist.
>
> **v4 changes (2026-11-30). These override the sections below where they conflict:**
> - **Fetch run projection:** feed info comes from a versioned JSON *fetch run projection* (`src/farmgrid_feeder/projections/fetch_run_projection.v1.json`, a stub today; published by conex later). It holds every feed's config, auth, fetch config, dataset **and fields**. `GET /feeder/feeds/effective-configs`, the spec loader, the snapshot and `fieldIdentities.json` are dropped.
> - **POST only:** the server endpoints are `POST /feeder/fetch-runs` (open), `POST /feeder/fetch-runs/:n/close` (conex) and `POST /landing-zone/feed-payloads` (farmgrid). `GET /feeder/fetch-runs` is dropped.
> - **Simpler layout** (see README.md): `config.py`, `models.py`, `errors.py`, `projections/`, `gateways/`, `services/`, `resources.py`, `components/`, `defs/`.
> - **Removed for now:** the failure sensor, the preflight job, `FetchRunOperationsComponent`, the scaffolder, the call log, and the tests.

## Context

`farmgrid-api-server/scripts/feeder/runFeeds.ts` is a temporary script whose README says it gets "replaced by Dagster in Phase 3". It:
1. reads feed configs straight from the conex Postgres DB;
2. calls three providers once per field (Open-Meteo, USNO, MeteoBlue);
3. writes conex `feeder_ops.fetch_runs` and `fetch_records`;
4. lands raw responses in farmgrid `landing_zone.feed_payloads`.

All of that is **one fetch run**. This plan replaces the script with a Dagster project in `play-dagster/`:
- **Built on Dagster Components:** `FetchRunComponent`, declared in yaml once per feed, and `FetchRunOperationsComponent`.
- **Uses the other Dagster concepts too:** assets, partitions, schedules, sensors, jobs/ops, resources, config, asset checks, pools, metadata.
- **Laid out like conex-api-server and farmgrid-api-server:** configs, constants, types, exceptions, lib, gateways, services, utils.
- **Every play-dagster file is named after the fetch run.**
- **Talks only to the two servers' HTTP endpoints, never a database.** New endpoints are added to both servers.

### Decisions already taken (from the user)

| Topic | Decision |
|---|---|
| Who writes conex `fetch_records` | The farmgrid landing endpoint, by calling conex |
| Fetch configs and fetch runs | Dagster reads configs and opens/closes runs through **conex-api-server endpoints** |
| Payload landing | Dagster calls the **farmgrid-api-server endpoint** |
| Auth on the endpoints Dagster calls | Public (no auth) for now |
| Open-Meteo partitions | Hourly |
| Deployment | Local only (`dg dev`) |
| `--mock` manual_input | Out of scope |
| play-dagster layout | Mirror the TS servers' folder layout |
| Feed declaration | Dagster **Components**; file names use the `fetch_run` naming |

The first implementation step replaces `play-dagster/PLAN.md` (v1, which assumed direct DB access) with this plan.

---

## 1. Architecture

```
                         ┌──────────────── conex-api-server (owns feeder / feeder_ops / lexicon) ───────────────┐
  Dagster ──(public)──►  │ GET  /api/0.0.1/feeder/feeds/effective-configs      feed + auth + fetch cfg + dataset     │
          ──(public)──►  │ POST /api/0.0.1/feeder/fetch-runs                   open fetch run (state running)        │
          ──(public)──►  │ POST /api/0.0.1/feeder/fetch-runs/{n}/close         close fetch run (server totals)       │
          ──(public)──►  │ GET  /api/0.0.1/feeder/fetch-runs?correlationId=…   find fetch runs (failure sensor)      │
  farmgrid ─(entra,      │ POST /api/0.0.1/feeder/fetch-records                create fetch records (internal, batch)│
           internal)──►  │ POST /api/0.0.1/feeder/fetch-records/{n}/fail       mark fetch record failed (internal)   │
                         └──────────────────────────────────────────────────────────────────────────────────────────┘
                         ┌──────────────── farmgrid-api-server (owns landing_zone) ────────────────────────────────┐
  Dagster ──(public)──►  │ POST /api/0.0.1/landing-zone/feed-payloads                                              │
                         │   checksum → conex create fetch_record → FeedPayloadService.landFeedPayload             │
                         │   → on failure: conex fail fetch_record                                                 │
                         └─────────────────────────────────────────────────────────────────────────────────────────┘
  Dagster ──httpx──► open-meteo / USNO / MeteoBlue  (one GET per field, no retries)
```

**Identifier rule:**
- Everything Dagster sees uses business numbers only: `feedNumber`, `fetchRunNumber`, `fetchRecordNumber`, `feedPayloadNumber` (conex `architecture-rules.md` Rule 1/9).
- UUIDs travel only on the farmgrid→conex internal route (Rule 9a), because `feed_payloads` stores `fetch_record_id`, `fetch_run_id` and `feed_id` as UUIDs.

### 1.1 Sequence: happy path (one feed, 2 fields, scheduled)

```
Dagster daemon    fetch run asset → FetchRunService        conex-api-server            provider     farmgrid-api-server              conex (internal)
   │ cron fires          │                                      │                          │                │                                │
   │─RunRequest(pk)─────►│─GET effective-configs?feedNumbers=N─►│                          │                │                                │
   │                     │◄──────── 200 {feeds:[cfg]} ──────────│                          │                │                                │
   │                     │ config check (pass|warn)             │                          │                │                                │
   │                     │─POST fetch-runs {feedNumber,trigger,window,2,runId,attempt}────►│                │                                │
   │                     │◄──────── 201 {fetchRun:{fetchRunNumber:R,state:running}} ───────│                │                                │
   │                     │ field 1: build request ─GET───────────────────────────────────►│                │                                │
   │                     │◄─────────────────────────────── 200 JSON ──────────────────────│                │                                │
   │                     │─POST feed-payloads {fetchRunNumber:R, sourceRecordKey, payload}────────────────►│─POST fetch-records ──────────►│
   │                     │                                      │                          │                │◄─201 {ids, landingUri} ────────│
   │                     │                                      │                          │                │ landFeedPayload → INSERT        │
   │                     │◄──────────── 201 {feedPayload, operation:created} ──────────────────────────────│                                │
   │                     │ field 2: same                        │                          │                │                                │
   │                     │─POST fetch-runs/R/close {unlandedFailures:[]}─►│                │                │                                │
   │                     │◄─ 201 {fetchRun:{state:success,landed:2}} ─────│                │                │                                │
   │                     │ MaterializeResult(metadata, check results)    │                │                │                                │
```

### 1.2 Failure flows

- **Provider error for one field:** the field is added to `unlandedFailures` and nothing is POSTed for it. The close then gives `partial`. The Dagster run succeeds, and the `fetch_run_records_complete` check gives WARN.
- **Farmgrid DB write fails after conex created the record:**
  - farmgrid calls `fail` on the conex record and returns a 500;
  - Dagster retries the POST 3 times, 1 s apart;
  - on retry, conex returns the existing record and resets it `failed→landed`, then farmgrid lands the payload again;
  - if it still fails, the field is added to `unlandedFailures`;
  - close removes keys that already have a failed record, so nothing is counted twice.
- **Dagster run killed mid-run:** the conex fetch run stays `running`. `fetch_run_failure_sensor` finds it with `GET fetch-runs?correlationId=<runId>&state=running` and closes it with `abortReason`, giving `failed`.
- **Retry:** a RetryPolicy retry gives `attempt = retry_number+1` and trigger `retry`. A UI re-execute (the `dagster/parent_run_id` tag) gives trigger `retry` with `parentCorrelationId`. Conex opens are idempotent on `(feed, correlationId, attempt)`.

---

## 2. conex-api-server: fetch-run control-plane endpoints

The checkout is on `feat/sensory-v2`. The drizzle models exist: `src/db/models/feeder/{feed,authProfile,fetchConfig}.drizzle.ts`, `feederOps/{fetchRun,fetchRecord}.drizzle.ts`, `lexicon/sourceDataset.drizzle.ts` (migration `0040`). Nothing uses them yet: there is no repository, service or route.

**Before starting**, read `CLAUDE.md` and these standards: `agent-os/standards/backend/{api,internal-api,endpoint-wiring,route-enforcement,controller-pattern,architecture-rules,db-layer,queries,error-classes,null-typing,enum-conventions}.md`, and `global/{error-handling,logging}.md`. Create the spec folder `agent-os/specs/<date-time>-feeder-fetch-run-api/`.

**Conventions:**
- Numbers come from `utils.generateSecureNumber()` (`src/utils/utils.ts:33`).
- Timestamps are `Math.floor(Date.now()/1000)`.
- Errors use `src/exceptions/*`.
- Every function gets an `// input: …; output: …` comment.
- Every response is `{ message, content }`; POST returns 201.
- Never hand-edit the generated files.

### 2.1 Seeded data these endpoints serve (from `feeder.sql` on `origin/feat/lexicon-feeder-twin-delivery`)

| feedNumber | slug | auth | fetch config | watermark |
|---|---|---|---|---|
| 1187210808 | meteoblue/basic-1h | `api_key` `{in:query,name:apikey}`, `secret_ref appsetting://sensory-fetch/METEOBLUE_API_KEY` | 5803519846: cron `0 0 * * *` UTC, timeout 600 | `query_window` forecast_days 7 |
| 6024366629 | open-meteo/current | `none` | 2098968633: cron `0 * * * *` UTC | `snapshot` |
| 4113769851 | usno/rstt-oneday | `none` | 2058197931: cron `0 0 * * *` UTC | `date_window` 1 day |

- All three have `retry_policy` `{"max_attempts":3,"delay":"PT1S","applies_to":"landing write…","provider_call":"not retried…"}` and `concurrency {"max_parallel_runs":1}`.
- `landing_target.table` is still `landing_zone.drafts`. It should be updated in the seed to `landing_zone.feed_payloads`; until then a check gives WARN.

### 2.2 OpenAPI (`docs/openapi-draft.yml`)

```yaml
  /api/{version}/feeder/feeds/effective-configs:
    parameters: [ { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } } ]
    get:
      tags: [Feeder]
      operationId: listFeedEffectiveConfigs
      summary: Feeds with auth profile, active fetch configs and source dataset (PUBLIC — interim)
      parameters:
        - { name: fetchMethod, in: query, required: false, schema: { type: string, enum: [api_pull, ftp_push, ftp_pull, webhook_push, stream_mqtt, stream_queue, manual_input, temp_table, internal_compute] } }
        - { name: status, in: query, required: false, schema: { type: string, enum: [active, inactive, error] } }
        - { name: feedNumbers, in: query, required: false, schema: { type: string, pattern: "^\\d{10}(,\\d{10})*$" } }
      responses:
        "200": { content: { application/json: { schema: { $ref: "./schemas/feeder/feeds/listFeedEffectiveConfigs.response.yml" } } } }
        "400": { description: Invalid query }
        "500": { description: Internal server error }

  /api/{version}/feeder/fetch-runs:
    parameters: [ { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } } ]
    get:
      tags: [FeederOps]
      operationId: listFetchRuns
      parameters:
        - { name: correlationId, in: query, required: false, schema: { type: string, format: uuid } }
        - { name: state, in: query, required: false, schema: { type: string, enum: [new, running, success, partial, failed, pending_auth] } }
        - { name: feedNumber, in: query, required: false, schema: { type: integer } }
        - { name: limit, in: query, required: false, schema: { type: integer, minimum: 1, maximum: 500 } }
      responses: { "200": { … listFetchRuns.response.yml }, "400": { description: FETCH_RUN_SELECTOR_REQUIRED }, "500": … }
    post:
      tags: [FeederOps]
      operationId: upsertFetchRun
      summary: Open a fetch run (create-only; idempotent on feed+correlationId+attempt) (PUBLIC — interim)
      requestBody: { required: true, content: { application/json: { schema: { $ref: "./schemas/feeder/fetchRuns/upsertFetchRun.request.yml" } } } }
      responses:
        "201": { … upsertFetchRun.response.yml }
        "400": { description: Invalid body or INVALID_WATERMARK_WINDOW }
        "404": { description: FEED_NOT_FOUND }
        "409": { description: FEED_NOT_ACTIVE | FETCH_CONFIG_NOT_UNIQUE }
        "500": …

  /api/{version}/feeder/fetch-runs/{fetchRunNumber}/close:
    parameters:
      - { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } }
      - { name: fetchRunNumber, in: path, required: true, schema: { type: integer } }
    post:
      tags: [FeederOps]
      operationId: closeFetchRun
      requestBody: { required: true, content: { application/json: { schema: { $ref: "./schemas/feeder/fetchRuns/closeFetchRun.request.yml" } } } }
      responses: { "201": { … closeFetchRun.response.yml }, "400": …, "404": { description: FETCH_RUN_NOT_FOUND }, "500": … }

  /api/{version}/feeder/fetch-records:
    parameters: [ { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } } ]
    post:
      tags: [Feeder]
      operationId: createFetchRecords
      x-api-surface: internal
      x-token-verifier: entra
      security: [ { bearerAuth: [] } ]
      requestBody: { required: true, content: { application/json: { schema: { $ref: "./schemas/internal/feeder/fetchRecords/createFetchRecords.request.yml" } } } }
      responses: { "201": { … }, "400": …, "401": …, "403": …, "500": … }

  /api/{version}/feeder/fetch-records/{fetchRecordNumber}/fail:
    parameters:
      - { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } }
      - { name: fetchRecordNumber, in: path, required: true, schema: { type: integer } }
    post:
      tags: [Feeder]
      operationId: failFetchRecord
      x-api-surface: internal
      x-token-verifier: entra
      security: [ { bearerAuth: [] } ]
      requestBody: { required: true, content: { application/json: { schema: { $ref: "./schemas/internal/feeder/fetchRecords/failFetchRecord.request.yml" } } } }
      responses: { "201": { … }, "404": { description: FETCH_RECORD_NOT_FOUND }, "401": …, "500": … }
```

- **Public routes:** leave out `security` and `x-token-verifier`, so the generator writes `isSecured: false`. The `resolveQrCode` route is an existing example.
- **Internal routes:** `src/routes/internalSurfaceGuard.ts` requires Entra plus `isSecured`. Farmgrid already has the workload, `azp` binding and `wl-api-invoker` grant (`02_workloads.sql` 7320000003, `04_service_grants.sql`), so no seed changes are needed.
- **Check at implementation time** how `tags[0]` maps to the controller folder for internal routes, and copy `resolveOrganizations`.

### 2.3 Schemas (`docs/schemas/feeder/**`, `docs/schemas/internal/feeder/**`)

`feeder/fetchRuns/fetchRun.yml` (a shared projection):
- **Required:** `fetchRunNumber`, `feedNumber`, `fetchConfigNumber`, `trigger`, `state`, `watermarkStartAt`, `watermarkEndAt`, `recordsExpected`, `recordsLanded`, `recordsFailed`, `bytesLanded`, `correlationId`, `attempt`, `startedAt`, `endedAt`, `errorSummary`.
- **Types:**
  - `trigger` is an enum: schedule | manual | webhook | backfill | retry.
  - `state` is an enum: new | running | success | partial | failed | pending_auth.
  - `recordsExpected`, `bytesLanded`, `startedAt` and `endedAt` are nullable integers.
  - `errorSummary` is a nullable object with `additionalProperties`.

`upsertFetchRun.request.yml`
```yaml
type: object
required: [feedNumber, trigger, watermarkStartAt, watermarkEndAt, recordsExpected, correlationId, attempt]
properties:
  feedNumber:          { type: integer }
  trigger:             { type: string, enum: [schedule, manual, backfill, retry] }
  watermarkStartAt:    { type: integer, description: "epoch s, inclusive" }
  watermarkEndAt:      { type: integer, description: "epoch s, exclusive, > start" }
  recordsExpected:     { type: integer, minimum: 0 }
  correlationId:       { type: string, format: uuid, description: "Dagster run id" }
  attempt:             { type: integer, minimum: 1 }
  parentCorrelationId: { type: string, format: uuid, nullable: true }
```

`upsertFetchRun.response.yml` / `closeFetchRun.response.yml`:
- `content: { fetchRun: $ref fetchRun.yml, operation }`.
- `operation` is `created | existing` for open and `updated | existing` for close.

`closeFetchRun.request.yml`:
- `unlandedFailures` (required, ≤500 items of `{ key: string, error: string ≤2000 }`).
- `abortReason` (nullable string, ≤2000).

`listFetchRuns.response.yml`: `content: { fetchRuns: [fetchRun] }`.

`listFeedEffectiveConfigs.response.yml`: `content: { feeds: [effectiveConfig] }`, with:
```yaml
effectiveConfig:
  feedNumber, feedSlug, feedName, fetchMethod, status, lexiconReleaseSemver   # scalars
  requestParams: object|null, landingTarget: object
  authProfile: { authProfileNumber, authType, authParams: object, secretRef, status } | null     # secretRef is a reference, never a secret
  activeFetchConfigs: [ { fetchConfigNumber, scheduleKind, scheduleExpr|null, timezone|null, watermark: object,
                          retryPolicy: object, timeoutSeconds, concurrency: object|null, rateLimit: object|null,
                          idempotencyKeyTpl|null } ]
  dataset: { datasetNumber, deliveryMethods: string[], supportedAuth: string[] } | null
```

`internal/feeder/fetchRecords/createFetchRecords.request.yml`:
- `records` (1–500 items).
- **Required per item:** `fetchRunNumber`, `sourceRecordKey` (≤500), `contentType`, `byteSize` (≥0), `checksum` (`^[0-9a-f]{64}$`), `landingUriBase`.
- **Nullable:** `fieldId` (uuid), `farmId` (uuid), `observedAt`.

`createFetchRecords.response.yml`: `content: { records: [ … ] }`. Each item has:
- `fetchRecordNumber`, `fetchRecordId`, `fetchRunNumber`, `fetchRunId`, `feedId`
- `sourceRecordKey`, `checksum`, `landingUri`, `landedAt`, `state`
- `operation` (`created|existing`, nullable)
- `error` (nullable: `FETCH_RUN_NOT_FOUND | FETCH_RUN_NOT_OPEN`)

`failFetchRecord.request.yml`: `{ reason: string, error: string|null }`. The response is `content: { fetchRecordNumber, state, operation: updated|existing }`.

### 2.4 Repositories (UUID-only, `repo*`, drizzle; every method try/catch, then log, then rethrow)

| Interface / file | Methods |
|---|---|
| `src/db/repository/feeder/feedConfigRepository{Interface,.postgres}.ts` | `repoListFeeds({fetchMethod, status, feedNumbers})` (archived excluded); `repoGetAuthProfilesByIds(ids)`; `repoGetActiveFetchConfigsByFeedIds(ids)` (status active, not archived); `repoGetSourceDatasetsByIds(ids)`; `repoGetReleaseSemversByIds(ids)` (governance.releases); `repoGetFeedByNumber(n)`. Batched with `= ANY($ids)`: 5 queries, no N+1 |
| `src/db/repository/feederOps/fetchRunRepository{Interface,.postgres}.ts` | `repoCreateFetchRun(run)`; `repoGetFetchRunByNumber(n)`; `repoGetFetchRunById(id)`; `repoGetFetchRunByCorrelation(feedId, correlationId, attempt)`; `repoListFetchRuns({correlationId, state, feedId, limit})`; `repoUpdateFetchRunClose(id, close)` (`WHERE state IN ('new','running') RETURNING *`) |
| `src/db/repository/feederOps/fetchRecordRepository{Interface,.postgres}.ts` | `repoCreateFetchRecord(rec)` (`ON CONFLICT (fetch_run_id, checksum) DO NOTHING RETURNING *`, re-read on no row → `{record, created}`); `repoGetFetchRecordByNumber(n)`; `repoUpdateFetchRecordState(id, state, rejectReason)`; `repoGetRunRecordStats(runId)` (`count FILTER (state='landed')`, `count FILTER (state='failed')`, `sum(byte_size) FILTER (landed)`, plus failed keys and reasons ≤500) |
| Domain classes | `src/db/models/feeder/feed.ts`, `feederOps/fetchRun.ts`, `feederOps/fetchRecord.ts` (getters and setters, like `conexOps/fetchInstance.ts`) |

### 2.5 Services

**`src/db/services/feeder/feedConfigService.ts` → `listEffectiveConfigs`**
1. Parse `feedNumbers`; invalid → `BadRequestError("INVALID_FEED_NUMBERS")`.
2. `repoListFeeds`. If empty, return `[]`.
3. Run the 4 batched lookups in `Promise.all`.
4. Map to the number-only projection.

**`src/db/services/feederOps/fetchRunService.ts`**

`upsertFetchRun`:
1. Feed by number → `NotFoundError("FEED_NOT_FOUND")`. Not active or archived → `ConflictError("FEED_NOT_ACTIVE")`.
2. `start >= end` → `BadRequestError("INVALID_WATERMARK_WINDOW")`.
3. If a run exists for `(feed, correlationId, attempt)`, return it as `existing`.
4. Active configs must number exactly 1 → otherwise `ConflictError("FETCH_CONFIG_NOT_UNIQUE")`.
5. `parentCorrelationId` → the newest run with that correlation for the feed → `parent_run_id`.
6. Insert:
   - `state` running, `started_at` now
   - `lexicon_release_id` from the feed
   - `records_landed` and `records_failed` 0
   - `fetch_run_number` = `generateSecureNumber()`, retried once on a 23505
7. Return `created`.

`closeFetchRun`:
1. By number → 404. If `state ∉ {new, running}`, return `existing`.
2. `stats = repoGetRunRecordStats`.
3. Remove `unlandedFailures` keys that already have a `failed` record.
4. `failed = stats.failed + unlanded.length`, `landed = stats.landed`.
5. State: if `abortReason`, then `failed`; otherwise if `failed == 0 && landed > 0`, then `success`; otherwise if `landed > 0`, then `partial`; otherwise `failed`.
6. `errorSummary`: `{errors:[...unlanded, ...failedRecordReasons], abortReason}`, or null when clean.
7. `repoUpdateFetchRunClose`. If no row comes back (closed concurrently), re-read and return `existing`. Otherwise return `updated`.

`listFetchRuns`:
- needs `correlationId` or `feedNumber`, otherwise `BadRequestError("FETCH_RUN_SELECTOR_REQUIRED")`;
- `limit` defaults to 100.

**`src/db/services/internal/feederFetchRecordService.ts`**

`createFetchRecords`:
- Resolve the run numbers in one query. Then, for each item in order:
  - **R1** run missing → item error `FETCH_RUN_NOT_FOUND`
  - **R2** run not `running` → `FETCH_RUN_NOT_OPEN`
  - **R3** `id = uuid`, `landingUri = landingUriBase + "/" + id`
  - **R4** insert: state landed, `landed_at` now, number from `generateSecureNumber()`
  - **R5** inserted → `created`
  - **R6** conflict → `existing`; if that record is `failed`, reset it to `landed` and clear `reject_reason` (a retried landing)
- Partial success: an item error never throws.

`failFetchRecord`:
- 404 if unknown;
- already failed → `existing`;
- otherwise set state failed and `reject_reason {reason, error}`, then return `updated`.

### 2.6 Controllers and wiring

- **Controllers:**
  - `src/controllers/feeder/feedConfigController.ts` (`listFeedEffectiveConfigs`)
  - `src/controllers/feederOps/fetchRunController.ts` (`upsertFetchRun`, `closeFetchRun`, `listFetchRuns`)
  - `src/controllers/internal/feederFetchRecordController.ts` (`createFetchRecords`, `failFetchRecord`)
  - Each follows `internalLookupController.resolveOrganizations`: `log.info`, `debug` with identifiers, call the service, `utils.sendResponseForApi(..., Registry.responseSchema)`, and in `catch` log and rethrow.
- **Messages:**
  - "Feed configs retrieved successfully"
  - "Fetch run opened" / "Fetch run already open for this correlation id"
  - "Fetch run closed" / "Fetch run already closed"
  - "Fetch runs retrieved successfully"
  - "Fetch records processed"
  - "Fetch record marked failed" / "Fetch record already failed"
- **Wiring:**
  - 6 exports in `src/controllers/index/index.ts`
  - 6 resolvers in `src/diSetUpInterface.ts` + `src/diSetUp.ts`
  - repositories, services and controllers registered with `awilix.asClass(...).inject(...).singleton()` (the pattern of `iFetchInstanceRepository`, ~L605)
  - then `npm run generate-routes-schemas`

### 2.7 Tests and docs (conex)

| File | Cases |
|---|---|
| `src/test/feeder/feedConfigService.unit.test.ts` | maps 3 seeded feeds; filters by method and numbers; empty; null auth profile; 0 or 2 active configs returned as an array; invalid numbers → 400 |
| `src/test/feederOps/fetchRunService.unit.test.ts` | open: created fields, existing, 404, 409 inactive, 409 configs, 400 window, parent resolution. Close: success, partial (failed record), partial (unlanded), failed, abort, already closed, dedupe of unlanded keys, null errorSummary, concurrent close. List: selector required |
| `src/test/internal/feederFetchRecordService.unit.test.ts` | landingUri, dedupe existing, R6 reset, R1/R2 item errors, mixed batch order; fail: updated / existing / 404 |
| repositories (×3) | where-clauses with a mocked db chain; conflict re-read; error logged and rethrown |
| controllers (×3) | pass-through, message per operation, rethrow |

- **Developer doc:** `developerDocs/feeder/fetch-run-api.md`.
- **Changelog:** only via `/generate-changelog`.

---

## 3. farmgrid-api-server: feed-payload landing endpoint

**Before starting**, read `CLAUDE.md` and these standards: `agent-os/standards/backend/{architecture-rules,controller-pattern,endpoint-wiring,error-classes,null-typing,route-enforcement}.md`. Create the spec folder `agent-os/specs/<date-time>-feed-payloads-landing-endpoint/`.

### 3.1 OpenAPI and schemas

```yaml
  /api/{version}/landing-zone/feed-payloads:
    parameters: [ { name: version, in: path, required: true, schema: { type: string, enum: ["0.0.1"] } } ]
    post:
      tags: [LandingZone]
      operationId: upsertFeedPayload
      summary: Land one raw feed payload (conex fetch record + landing_zone.feed_payloads). PUBLIC — no auth (interim).
      requestBody: { required: true, content: { application/json: { schema: { $ref: "./schemas/landingZone/feedPayloads/upsertFeedPayload.request.yml" } } } }
      responses:
        "201": { content: { application/json: { schema: { $ref: "./schemas/landingZone/feedPayloads/upsertFeedPayload.response.yml" } } } }
        "400": { description: Validation / FEED_PAYLOAD_EMPTY }
        "409": { description: FETCH_RUN_NOT_OPEN | FETCH_RUN_NOT_FOUND | FEED_PAYLOAD_FETCH_RECORD_EXISTS }
        "500": { description: CONEX_UNAVAILABLE | CONEX_AUTH_FAILED | DB error }
```
The route has no `security` and no `x-token-verifier`, so it generates as `isSecured: false`, like `hello`.

`upsertFeedPayload.request.yml`:
- **Required:** `fetchRunNumber` (integer), `sourceRecordKey` (string ≤500), `payload` (object, `additionalProperties: true`).
- **Nullable:** `fieldId` (uuid), `observedAt` (integer), `requestParams` (object).

`upsertFeedPayload.response.yml`:
- `content.operation`: `created|existing`.
- `content.feedPayload`: `{ feedPayloadNumber, fetchRecordNumber, fetchRunNumber, sourceRecordKey|null, checksum, byteSize, state (landed|transformed|failed), landedAt }`.

Example:
```http
POST /api/0.0.1/landing-zone/feed-payloads
{ "fetchRunNumber": 5129934410, "sourceRecordKey": "eeeeeeee-0000-4000-8000-000000000001:2026-11-30",
  "fieldId": "eeeeeeee-0000-4000-8000-000000000001", "observedAt": null,
  "requestParams": { "url": "https://aa.usno.navy.mil/api/rstt/oneday?date=2026-11-30&coords=46.9,-97.2&tz=-6&dst=true",
                     "partition": "2026-11-30", "identity": { "fieldId": "…", "latitude": 46.9, "longitude": -97.2 } },
  "payload": { "apiversion": "4.0.1", "properties": { "data": {…} }, "type": "Feature" } }
→ 201 { "message": "Feed payload landed", "content": { "operation": "created", "feedPayload": { "feedPayloadNumber": 3348120957,
        "fetchRecordNumber": 7710293845, "fetchRunNumber": 5129934410, "sourceRecordKey": "…:2026-11-30",
        "checksum": "9f2c…", "byteSize": 1834, "state": "landed", "landedAt": 1795996800 } } }
```

### 3.2 Conex gateway (reuses the existing `ConexApiClient` stack)

- **`src/configs/{development,staging,production}/serviceConfigs/service.yml`**, under `conexApiServer.internalApi.endpointsConfig`:
  - `createFetchRecords: { path: "/api/{version}/feeder/fetch-records", method: POST, version: "0.0.1" }`
  - `failFetchRecord: { path: "/api/{version}/feeder/fetch-records/:fetchRecordNumber/fail", method: POST, version: "0.0.1" }`
- **`src/lib/conexApiClient.ts`:** add `createFetchRecords(input)` and `failFetchRecord(number, input)`. Copy `resolveOrganizations`: `sendConfiguredRequest(key, {surface:"internal", body, pathParams})`, then `mapConexResponseToError` when `>= 400`. The default retries (3, transport errors and 408/429/5xx) are safe because conex dedupes.
- **`src/gateways/conex/feederGateway{Interface,}.ts`** (`IFeederGateway`):
  - `createFetchRecord(item)` sends a batch of 1:
    - item `FETCH_RUN_NOT_OPEN` / `FETCH_RUN_NOT_FOUND` → `ConflictError` (409; a 404 is reserved for route drift);
    - an empty result → `ServerError("CONEX_FETCH_RECORD_MISSING")`.
  - `failFetchRecord(number, reason, error)`.
- **Wire types and drift check:** types in `src/gateways/conex/conexGatewayTypes.ts`; fixture `src/test/fixtures/conexInternal/createFetchRecords.response.json`.

### 3.3 `src/db/services/landingZone/feedLandingService{Interface,}.ts`

This is the script's `landRecord` (`scripts/feeder/runFeeds.ts` ~L1047), moved into the server:
```ts
async upsertFeedPayload(input) {
  if (!input.payload || Object.keys(input.payload).length === 0) throw new BadRequestError("FEED_PAYLOAD_EMPTY", "Payload must be a non-empty object");
  const bodyText = JSON.stringify(input.payload);
  const checksum = sha256(bodyText); const byteSize = Buffer.byteLength(bodyText, "utf8");
  const record = await this.feederGateway.createFetchRecord({ fetchRunNumber, sourceRecordKey, fieldId: fieldId ?? null, farmId: null,
                     contentType: "application/json", byteSize, checksum, observedAt: observedAt ?? null,
                     landingUriBase: "pg://landing_zone.feed_payloads" });
  try {
    const landed = await this.feedPayloadService.landFeedPayload({ fetchRecordId: record.fetchRecordId, fetchRunId: record.fetchRunId,
                     feedId: record.feedId, landingUri: record.landingUri, payload, checksum, landedAt: record.landedAt,
                     sourceRecordKey, requestParams: requestParams ?? null, observedAt: observedAt ?? null });
    return { operation: landed.operation, feedPayload: { feedPayloadNumber: landed.feedPayload.feedPayloadNumber,
             fetchRecordNumber: record.fetchRecordNumber, fetchRunNumber, sourceRecordKey, checksum, byteSize,
             state: landed.feedPayload.state, landedAt: landed.feedPayload.landedAt } };
  } catch (error) {
    log.error("Failed to land feed payload — marking conex fetch record failed", {...});
    try { await this.feederGateway.failFetchRecord(record.fetchRecordNumber, "feed payload write failed", message); }
    catch (e) { log.error("Failed to mark conex fetch record failed — record stays landed without payload", {...}); }
    throw error;
  }
}
```
- **Checksum:** the server computes it over `JSON.stringify(payload)`; the script hashed the raw bytes. All callers get one rule.
- **`operation`** reflects the farmgrid row.

### 3.4 Repository hardening, controller, wiring

- **`feedPayloadRepository.postgres.ts` → `repoUpsertFeedPayload` catch:** if `(error.cause ?? error).code === "23505"`:
  - constraint `feed_payloads_fetch_record_id_unique` → `ConflictError("FEED_PAYLOAD_FETCH_RECORD_EXISTS")`;
  - constraint `feed_payloads_fetch_run_checksum_unique` → `ConflictError("FEED_PAYLOAD_DUPLICATE")`. `FeedPayloadService.landFeedPayload` catches it, re-reads and returns `Existing`.
- **Controller** (`src/controllers/landingZone/feedPayloadController.ts` → `upsertFeedPayload`):
  - like `draginoLse01Controller.ts`;
  - `req.body as UpsertFeedPayloadInput` (Zod has validated it);
  - message "Feed payload landed" / "Feed payload already landed";
  - the payload is never logged.
- **Wiring:**
  - export `upsertFeedPayload` from `src/controllers/index/index.ts`
  - `resolveUpsertFeedPayload` in `diSetUpInterface.ts` / `diSetUp.ts`
  - build `FeederGateway(conexApiClient)`, `FeedLandingService(feederGateway, feedPayloadService)` and `FeedPayloadController`, and register them
  - replace the "No controller: feed payloads are written … by the feeder scripts only" comment
  - then `npm run generate-routes-schemas`
- **Body size:** within `express.json({limit:"5mb"})` (`src/server.ts:237`).

### 3.5 Tests and docs (farmgrid)

| File | Cases |
|---|---|
| `src/test/landingZone/feedLandingService.unit.test.ts` | sha256 and byteSize; gateway args; created; existing; empty → 400 with no conex call; write fails → `failFetchRecord` + rethrow; fail-call also fails → original error rethrown; gateway Conflict propagates |
| `src/test/gateways/feederGateway.unit.test.ts` | batch of 1; item errors → Conflict; empty → ServerError; conex 400/401/404/500/transport mapped |
| `src/test/landingZone/feedPayloadRepository.unit.test.ts` | 23505 on both constraints; other errors unchanged |
| `src/test/landingZone/feedPayloadService.unit.test.ts` | DUPLICATE → re-read → Existing |
| `src/test/unit/landingZone/feedPayloadController.unit.test.ts` | created message, existing message, rethrow |

- **Developer doc:** `developerDocs/api/landingZone/feed-payloads.md`.
- **Mark the script deprecated:** `scripts/feeder/README.md`; it is deleted in P6.

---

## 4. play-dagster: the fetch-run Dagster project

### 4.1 Layout: mirrors the TS servers; everything named after the fetch run

| TS server | play-dagster | Role |
|---|---|---|
| `server.ts` + `diSetUp.ts` | `definitions.py` + `resources/fetch_run_resource.py` | Composition root and DI container |
| `configs/<env>/{envConfigs,serviceConfigs}` | `configs/<env>/{env_configs,service_configs}` + `configs/config_loader.py` | URLs, endpoint paths, HTTP defaults (`${VAR}` expanded) |
| `constants/`, `types/`, `exceptions/`, `utils/` | same names | Enums, pydantic DTOs, typed errors, helpers |
| `lib/` | `lib/` | Generic HTTP client with retries, secret resolver, field identity loader, spec loader, call log |
| `gateways/conex/*` | `gateways/conex/`, `gateways/farmgrid/`, `gateways/providers/` | One gateway per external system: interface + implementation + wire types + error mapping |
| `db/services/` | `services/` | Business logic in plain Python (no Dagster import) |
| `controllers/` + `routes/` | `components/` (declaration) → `assets/`, `checks/`, `schedules/`, `sensors/`, `jobs/` | Dagster entry points: thin, call services |
| `src/test/` | `tests/` (same sub-folders) | pytest |

Dependency direction:
```
defs/*.yaml ─► components ─► assets / checks / schedules / sensors / jobs ─► services ─► gateways ─► lib
                                                       all layers use ─► types · constants · exceptions · utils · configs
```
Services never import Dagster. Gateways hold no business rules. Assets, schedules, sensors and jobs hold no business logic.

```
play-dagster/
├── PLAN.md                                        replaced by this plan (P0)
├── README.md                                      setup, dg commands, how to add a feed
├── pyproject.toml  uv.lock  .gitignore  .env.example  dagster.yaml  fieldIdentities.example.json
├── src/farmgrid_feeder/
│   ├── definitions.py                             dg.Definitions = load_from_defs_folder(defs/) (components + resources)
│   ├── configs/
│   │   ├── config_loader.py
│   │   └── development/
│   │       ├── env_configs/environment.yml        base URLs, CA bundle, field identities path (${VAR})
│   │       └── service_configs/service.yml        endpoint paths + HTTP defaults for conex, farmgrid, providers
│   ├── constants/
│   │   └── fetch_run_constants.py                 FetchRunTrigger, FetchRunState, FetchRunWatermarkStrategy, AuthType, LANDING_TABLE
│   ├── types/
│   │   ├── fetch_run_feed_config.py               EffectiveFeedConfig, AuthProfile, FetchConfig, Dataset
│   │   ├── fetch_run.py                           FetchRun, FetchRunWindow, UnlandedFailure, FetchRunReport
│   │   ├── fetch_run_record.py                    FetchRunFieldOutcome, FeedPayloadLandResult
│   │   ├── fetch_run_field_identity.py            FieldIdentity
│   │   └── fetch_run_request.py                   BuiltRequest, FetchRunConfigCheckResult
│   ├── exceptions/
│   │   └── fetch_run_errors.py                    FetchRunConfigError, FetchRunPartitionNotAllowedError, MissingPlaceholderError,
│   │                                              ProviderError, ConexGatewayError, FeedPayloadRejectedError, FeedPayloadFailedError
│   ├── lib/
│   │   ├── http_client.py                         generic request + retry (like genericRequestService.ts)
│   │   ├── secret_resolver.py                     env: / appsetting:// / none://
│   │   ├── field_identity_loader.py               fieldIdentities.json
│   │   ├── fetch_run_spec_loader.py               load all api_pull specs once per code-location load (+ snapshot fallback)
│   │   └── fetch_run_call_log.py                  API inventory → run metadata
│   ├── gateways/
│   │   ├── conex/
│   │   │   ├── conex_fetch_run_gateway_interface.py     IConexFetchRunGateway (Protocol)
│   │   │   ├── conex_fetch_run_gateway.py               list_effective_configs, open_fetch_run, close_fetch_run, list_fetch_runs
│   │   │   ├── conex_gateway_types.py
│   │   │   └── conex_error_mapping.py
│   │   ├── farmgrid/
│   │   │   ├── farmgrid_feed_payload_gateway_interface.py   IFarmgridFeedPayloadGateway
│   │   │   ├── farmgrid_feed_payload_gateway.py             land_feed_payload (retries 3 × 1 s on 5xx/transport)
│   │   │   ├── farmgrid_gateway_types.py
│   │   │   └── farmgrid_error_mapping.py
│   │   └── providers/
│   │       ├── provider_gateway_interface.py              IProviderGateway
│   │       └── provider_gateway.py                        get(BuiltRequest, timeout) → payload; no retries
│   ├── services/
│   │   ├── fetch_run_service.py                   FetchRunService.run(...) → FetchRunReport (the whole fetch run)
│   │   ├── fetch_run_config_check_service.py      rules V1–V16
│   │   ├── fetch_run_request_builder_service.py   placeholders, URL, query params, redaction
│   │   ├── fetch_run_auth_service.py              auth strategy registry
│   │   ├── fetch_run_watermark_service.py         strategy registry: partition keys, windows, backfill guard
│   │   └── fetch_run_preflight_service.py         config + live check, no writes
│   ├── resources/
│   │   └── fetch_run_resource.py                  FetchRunResource (ConfigurableResource = DI container)
│   ├── components/
│   │   ├── fetch_run_component.py                 FetchRunComponent: one per feed → asset + checks + job + schedule
│   │   ├── fetch_run_component_scaffolder.py      `dg scaffold defs … --json-params '{"feed_number": …}'`
│   │   └── fetch_run_operations_component.py      FetchRunOperationsComponent: preflight job + failure sensor
│   ├── assets/
│   │   ├── fetch_run_assets.py                    build_fetch_run_asset(spec, attrs) (thin; calls FetchRunService)
│   │   └── fetch_run_asset_metadata.py            MaterializeResult metadata (fields table, counts, API calls)
│   ├── checks/
│   │   └── fetch_run_checks.py                    fetch_run_records_complete, fetch_run_landing_target
│   ├── schedules/
│   │   └── fetch_run_schedules.py                 build_fetch_run_schedule (current partition, not previous)
│   ├── sensors/
│   │   └── fetch_run_failure_sensor.py            closes orphaned conex fetch runs
│   ├── jobs/
│   │   ├── fetch_run_jobs.py                      build_fetch_run_job(spec, asset)
│   │   └── fetch_run_preflight_job.py             build_fetch_run_preflight_job(attrs) (ops + DynamicOut)
│   ├── utils/
│   │   ├── fetch_run_partitions.py                strategy → Daily/Hourly partitions definition
│   │   ├── fetch_run_keys.py                      asset key, job/schedule names
│   │   ├── fetch_run_triggers.py                  trigger_from(context)
│   │   ├── fetch_run_payload.py                   normalise_payload, source_record_key
│   │   └── time_utils.py
│   └── defs/                                      Dagster Components instances (load_from_defs_folder)
│       ├── fetch_run_resources/
│       │   └── definitions.py                     @dg.definitions → resources={"fetch_run": FetchRunResource(...)}
│       ├── fetch_runs/
│       │   ├── usno_rstt_oneday/defs.yaml         FetchRunComponent, feed_number 4113769851
│       │   ├── open_meteo_current/defs.yaml       FetchRunComponent, feed_number 6024366629
│       │   └── meteoblue_basic_1h/defs.yaml       FetchRunComponent, feed_number 1187210808 (schedule STOPPED)
│       └── fetch_run_operations/defs.yaml         FetchRunOperationsComponent
└── tests/
    ├── conftest.py                                fake gateways, seeded specs, field identities
    ├── fixtures/                                  effective_configs.json, usno/open_meteo/meteoblue responses
    ├── services/  gateways/  lib/  components/  assets/  schedules/  sensors/  jobs/  utils/
    └── test_definitions.py
```

### 4.2 Dagster Components: how they are used

**`FetchRunComponent`** (`components/fetch_run_component.py`): one instance per feed, so each feed is a reviewable yaml file.
```python
class FetchRunComponent(dg.Component, dg.Model, dg.Resolvable):
    """One conex feed → one fetch-run asset (+ checks, job, schedule)."""
    feed_number: int
    partition_start: str
    schedule_status: Literal["RUNNING", "STOPPED"] = "STOPPED"
    default_field_ids: list[str] | None = None        # default run config
    asset_key_prefix: list[str] = ["landing"]
    max_runtime_seconds: int | None = None            # default timeoutSeconds × fields + 60
    group_name: str = "fetch_runs"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        spec = fetch_run_spec_loader.get(self.feed_number)        # one conex call per load, cached across instances; snapshot fallback
        if spec is None:
            return dg.Definitions()          # logged: feed not found / not api_pull; `dg check defs` shows the warning
        asset = build_fetch_run_asset(spec, self)
        job = build_fetch_run_job(spec, asset)
        schedules = [build_fetch_run_schedule(spec, job, self)] if spec.fetch_config.schedule_kind == "cron" else []
        return dg.Definitions(assets=[asset], jobs=[job], schedules=schedules)
```

`defs/fetch_runs/usno_rstt_oneday/defs.yaml`:
```yaml
type: farmgrid_feeder.components.fetch_run_component.FetchRunComponent
attributes:
  feed_number: 4113769851
  partition_start: "2026-12-01"
  schedule_status: RUNNING
```
`meteoblue_basic_1h/defs.yaml` sets `schedule_status: STOPPED` (quota: start it by hand). `open_meteo_current/defs.yaml` sets `RUNNING`.

**`FetchRunOperationsComponent`** (`components/fetch_run_operations_component.py`): one instance.
```python
class FetchRunOperationsComponent(dg.Component, dg.Model, dg.Resolvable):
    failure_sensor_status: Literal["RUNNING", "STOPPED"] = "RUNNING"
    preflight_pool: str = "provider:preflight"
    def build_defs(self, context) -> dg.Definitions:
        return dg.Definitions(jobs=[build_fetch_run_preflight_job(self)], sensors=[build_fetch_run_failure_sensor(self)])
```
`defs/fetch_run_operations/defs.yaml`: `type: …FetchRunOperationsComponent`, `attributes: { failure_sensor_status: RUNNING }`.

**Component features this relies on:**
- **Resolvable model:** the yaml is schema-validated by `dg check yaml`, and attributes are documented via `dg docs` / `dg list components`.
- **Scaffolding:** `fetch_run_component_scaffolder.py` implements `dg.Scaffolder` with a params model `{feed_number: int, partition_start: str}` and is attached with `@dg.scaffold_with(FetchRunComponentScaffolder)`. Adding a feed is then:
  1. insert the rows in conex;
  2. `dg scaffold defs farmgrid_feeder.components.fetch_run_component.FetchRunComponent fetch_runs/<name> --json-params '{"feed_number": 1234567890, "partition_start": "2026-12-01"}'`;
  3. reload.

  No Python change is needed.
- **`registry_modules`:** set in `pyproject.toml` so `dg list components` shows both types.
- **`dg list defs`:** shows every asset, job, schedule and sensor the components produced.

**Resources** are not a component. `defs/fetch_run_resources/definitions.py` uses `@dg.definitions` to return `Definitions(resources={"fetch_run": FetchRunResource(...)})`, built from `configs/` + `EnvVar`. Components and resources merge through `load_from_defs_folder`.

**`fetch_run_spec_loader`** (`lib/`):
- On the first `get()` in a load, it calls `GET effective-configs?fetchMethod=api_pull`, caches the result for the process, and writes `.feeder_snapshot.json`.
- If conex is unreachable, it reads the snapshot and logs a warning, so the code location still loads.
- A new cron or feed in conex needs a **reload**. URL, auth and template changes apply at run time, because the service re-reads the config on every run.

### 4.3 `FetchRunResource` (`resources/fetch_run_resource.py`): the DI container, like `diSetUp.ts`

```python
class FetchRunResource(dg.ConfigurableResource):
    conex_base_url: str
    farmgrid_base_url: str
    ca_bundle: str | None = None
    field_identities_path: str
    environment: str = "development"
    farmgrid_auth_mode: Literal["none", "entra_client_credentials"] = "none"

    def conex_gateway(self, call_log=None) -> IConexFetchRunGateway: ...
    def farmgrid_gateway(self, call_log=None) -> IFarmgridFeedPayloadGateway: ...
    def provider_gateway(self) -> IProviderGateway: ...
    def fetch_run_service(self, call_log) -> FetchRunService: ...      # wires gateways + check/request/auth/watermark services
    def preflight_service(self, call_log) -> FetchRunPreflightService: ...
```
- Endpoint paths and retry defaults come from `configs/<env>/service_configs/service.yml`.
- URLs come from `EnvVar` (`CONEX_API_BASE_URL`, `FARMGRID_API_BASE_URL`, `API_CA_BUNDLE`, `FIELD_IDENTITIES_PATH`).
- In tests, `FetchRunResource` is replaced by a fake that returns services built on fake gateways.

### 4.4 The fetch-run asset (`assets/fetch_run_assets.py`): a thin controller

```python
class FetchRunConfig(dg.Config):
    field_ids: list[str] | None = None

def build_fetch_run_asset(spec: EffectiveFeedConfig, attrs: FetchRunComponent) -> dg.AssetsDefinition:
    strategy = watermark_strategy_for(spec)
    tz = spec.fetch_config.timezone or "UTC"
    key = fetch_run_asset_key(spec, attrs.asset_key_prefix)          # landing/usno/rstt_oneday
    @dg.asset(key=key, group_name=attrs.group_name, kinds={"api"}, description=spec.feed_name,
              partitions_def=fetch_run_partitions_def(strategy, tz, attrs.partition_start),
              pool=f"provider:{spec.provider_slug}",
              check_specs=fetch_run_check_specs(key),
              tags={"provider": spec.provider_slug, "fetch_method": "api_pull"},
              metadata={"feed_number": spec.feed_number, "schedule_expr": spec.fetch_config.schedule_expr,
                        "timezone": tz, "watermark_strategy": strategy.name, "backfillable": strategy.backfillable})
    def _fetch_run(context: dg.AssetExecutionContext, config: FetchRunConfig, fetch_run: FetchRunResource) -> dg.MaterializeResult:
        call_log = FetchRunCallLog()
        trigger, parent = trigger_from(context)
        try:
            report = fetch_run.fetch_run_service(call_log).run(
                feed_number=spec.feed_number, partition_key=context.partition_key, trigger=trigger,
                correlation_id=context.run.run_id, parent_correlation_id=parent, attempt=context.retry_number + 1,
                field_ids=config.field_ids or attrs.default_field_ids, log=context.log)
        except (FetchRunConfigError, FetchRunPartitionNotAllowedError) as e:
            raise dg.Failure(str(e), metadata={"api_calls": call_log.as_metadata()})
        metadata = fetch_run_asset_metadata(report, call_log)
        if report.fetch_run.state == "failed":
            raise dg.Failure(f"fetch run {report.fetch_run.fetch_run_number} failed: nothing landed", metadata=metadata)
        return dg.MaterializeResult(metadata=metadata, check_results=fetch_run_check_results(report))
    return _fetch_run
```

### 4.5 `FetchRunService.run` (`services/fetch_run_service.py`): the whole fetch run, plain Python

```python
class FetchRunService:
    def __init__(self, conex: IConexFetchRunGateway, farmgrid: IFarmgridFeedPayloadGateway, provider: IProviderGateway,
                 secrets: SecretResolver, fields: FieldIdentityLoader, config_check: FetchRunConfigCheckService,
                 request_builder: FetchRunRequestBuilderService, watermark: FetchRunWatermarkService): ...

    # input: feed number, partition key, trigger, correlation id, attempt, field filter; output: FetchRunReport
    def run(self, *, feed_number, partition_key, trigger, correlation_id, parent_correlation_id, attempt, field_ids, log) -> FetchRunReport:
        cfgs = self.conex.list_effective_configs(fetch_method=None, feed_numbers=[feed_number])
        if not cfgs: raise FetchRunConfigError(f"feed {feed_number} not found in conex")
        cfg = cfgs[0]
        check = self.config_check.check(cfg)
        if check.status == "fail": raise FetchRunConfigError("config check failed: " + " | ".join(check.issues))
        strategy = self.watermark.strategy_for(cfg); tz = cfg.fetch_config.timezone or "UTC"
        strategy.assert_allowed(partition_key, now_utc(), tz)              # backfill guard
        window = strategy.window(partition_key, tz, cfg.fetch_config.watermark)
        identities = self.fields.list(field_ids)
        if not identities: raise FetchRunConfigError("no field identities to fetch")

        fetch_run = self.conex.open_fetch_run(feed_number=feed_number, trigger=trigger, window=window,
                        records_expected=len(identities), correlation_id=correlation_id, attempt=attempt,
                        parent_correlation_id=parent_correlation_id)
        outcomes, unlanded = [], []
        try:
            for identity in identities:
                outcome = self._fetch_and_land(cfg, identity, window, partition_key, fetch_run.fetch_run_number, log)
                outcomes.append(outcome)
                if outcome.landed != "pass":
                    unlanded.append(UnlandedFailure(key=outcome.source_record_key, error=outcome.issue or "unknown"))
        finally:
            closed = self.conex.close_fetch_run(fetch_run.fetch_run_number, unlanded)
        return FetchRunReport(fetch_run=closed, outcomes=outcomes, check=check)

    def _fetch_and_land(self, cfg, identity, window, partition_key, fetch_run_number, log) -> FetchRunFieldOutcome:
        key = source_record_key(identity.field_id, partition_key)
        outcome = FetchRunFieldOutcome(field_id=identity.field_id, source_record_key=key, live="skip", landed="skip")
        try:
            req = self.request_builder.build(cfg, identity, window.runtime, self.secrets)
            outcome.redacted_url = req.redacted_url
            payload = normalise_payload(self.provider.get(req, cfg.fetch_config.timeout_seconds))
            outcome.live = "pass"
        except (MissingPlaceholderError, ProviderError) as e:
            outcome.live, outcome.issue = "fail", str(e); log.warning(f"live check failed for field {identity.field_id}: {e}"); return outcome
        try:
            res = self.farmgrid.land_feed_payload(fetch_run_number=fetch_run_number, source_record_key=key,
                      field_id=identity.field_id, payload=payload, observed_at=None,
                      request_params={"url": req.redacted_url, "partition": partition_key, "identity": identity.model_dump(by_alias=True)})
            outcome.landed, outcome.operation, outcome.feed_payload_number = "pass", res.operation, res.feed_payload_number
        except (FeedPayloadRejectedError, FeedPayloadFailedError) as e:
            outcome.landed, outcome.issue = "fail", str(e); log.error(f"landing failed for field {identity.field_id}: {e}")
        return outcome
```
- **Close is always called**, even on an unexpected exception (the `finally`).
- **If close itself fails** (conex down), the exception propagates and the Dagster run fails. The failure sensor then closes the fetch run.

### 4.6 Services: rules and algorithms

**`fetch_run_config_check_service.py`.** The rules are ported from `runFeeds.ts` L291–560, with the same messages:

| # | Rule | Severity |
|---|---|---|
| V1 | exactly one active fetch config (`expected exactly 1 active fetch config, found n`) | fail |
| V2 | a cron kind with an empty expression | fail |
| V3 | invalid cron (Dagster `is_valid_cron_string`) | fail |
| V4 | an expression set on a non-cron kind | warn |
| V5 | dataset missing | fail |
| V6 | I2: `fetch_method` not in `delivery_methods` | fail |
| V7 | I3: the dataset needs auth but the feed has none | fail |
| V8 | auth profile not active | fail |
| V9 | `auth_params` don't fit the auth type (api_key `in`/`name`, basic `username`, jwt `issuer`; others unsupported) | fail |
| V10 | the secret is needed but unresolvable (`env:` / `appsetting://`) | fail |
| V11 | api_pull with `jwt_bearer` | fail |
| V12 | `base_url_template` missing | fail |
| V13 | a placeholder not in `identity` or the runtime keys (`date`) | fail |
| V14 | `iterate != "field"` | fail |
| V15 | watermark strategy not snapshot / date_window / query_window | fail |
| V16 | `landing_target.table != landing_zone.feed_payloads` | warn |
| V17 | `timezone` is not a valid IANA name. This replaces the script's "UTC only" warning, because Dagster schedules support any timezone | fail |

**`fetch_run_request_builder_service.py`**
1. Fill `{name}`, with runtime values winning over identity. A missing value raises `MissingPlaceholderError`.
2. URL-encode each value. Booleans become lowercase `true`/`false`, as JS does (USNO `dst`). An integer-valued float becomes an int, so the URLs stay byte-identical to the script's.
3. Merge `query_params`.
4. Take `redacted_url` **before** auth.
5. Apply auth through `fetch_run_auth_service`.

**`fetch_run_auth_service.py`**
- Registry: `none`; `api_key` (`in` query/header, `name`, optional `prefix`); `basic` (`Authorization: Basic …`); `jwt_bearer` (validate only, never applied).
- A new auth type is one class.

**`fetch_run_watermark_service.py`**

| Strategy | Partitions (`utils/fetch_run_partitions.py`) | Key for a schedule tick | Window | `{date}` | Backfill |
|---|---|---|---|---|---|
| `date_window` (USNO) | `DailyPartitionsDefinition(start, timezone=tz)` | the tick's date in tz | `[day, +date_window_days)` | partition date | allowed |
| `query_window` (MeteoBlue) | Daily | the tick's date | `[day, +forecast_days)` | partition date | blocked (only today) |
| `snapshot` (Open-Meteo) | `HourlyPartitionsDefinition(start, timezone=tz)` (`YYYY-MM-DD-HH:MM`) | the tick's hour | `[hour, +1h)` | the hour's date | blocked (only the current hour) |

`assert_allowed` raises `FetchRunPartitionNotAllowedError` when the partition is not current for a non-backfillable strategy.

**`fetch_run_preflight_service.py`:** for each feed, the config check, plus a provider GET per field for api_pull. Nothing is written to either server.

**`utils/fetch_run_payload.py`**
- `normalise_payload`: a list → `{"items": list}`; `None`, empty, or a scalar → `ProviderError("provider returned an empty response")`.
- `source_record_key = f"{field_id}:{partition_key}"`.

### 4.7 Gateways and lib

- **`lib/http_client.py`:** `request(method, path, *, json=None, params=None, path_params=None, attempts, backoff_ms, timeout_ms, retry_on={408,429,500,502,503,504}+transport)`. It returns `(status, body)` and logs to the call log (operation, path, status, ms, ok, error). Bodies are never logged.
- **`ConexFetchRunGateway`:**
  - `list_effective_configs(fetch_method, feed_numbers)`
  - `open_fetch_run(...)` → `FetchRun`
  - `close_fetch_run(n, unlanded, abort_reason=None)` → `FetchRun`
  - `list_fetch_runs(correlation_id, state)`
  - Errors go through `conex_error_mapping.py`: transport/5xx → `ConexGatewayError(retryable)`, 404 → `ConexGatewayError("FEED_NOT_FOUND" | "FETCH_RUN_NOT_FOUND")`, 409 → `FetchRunConfigError`, 400 → `ConexGatewayError`.
- **`FarmgridFeedPayloadGateway.land_feed_payload(...)`** → `FeedPayloadLandResult`:
  - 201 → result (operation `created` / `existing`)
  - 400 / 409 → `FeedPayloadRejectedError`, not retried
  - 5xx / transport, after 3 × 1 s → `FeedPayloadFailedError`
  - `auth_mode` `none` now; later `entra_client_credentials` (azure-identity bearer)
- **`ProviderGateway.get(req, timeout_s)`:**
  - no retries
  - 401/403 → "auth rejected by provider (HTTP n)"; non-2xx → "provider returned HTTP n"; invalid JSON; timeout
  - errors use `redacted_url` only
- **`lib/secret_resolver.py`:** `env:NAME` → `os.environ[NAME]`; `appsetting://<app>/<NAME>` → `os.environ[NAME]` (the seeded MeteoBlue ref, so no DB edit is needed); `none://`, `session://` → `None`.
- **`lib/field_identity_loader.py`:** reads `FIELD_IDENTITIES_PATH`. A missing file gives `[]` and a warning; an unknown filter id raises an error.

### 4.8 Checks, job, schedule, sensor, preflight

- **`checks/fetch_run_checks.py`:**
  - `fetch_run_records_complete`: passes when `state == success`; WARN on partial.
  - `fetch_run_landing_target`: WARN while the conex `landing_target.table` is `landing_zone.drafts`.
  - Both are returned in `MaterializeResult.check_results` and are non-blocking.
- **`jobs/fetch_run_jobs.py`:** `define_asset_job(f"fetch_run_{slug}_job", selection=[key], partitions_def=…, tags={"feed_number": str(n), "provider": slug, "dagster/max_runtime": str(max_runtime)})`.
- **`schedules/fetch_run_schedules.py`:**
  ```python
  @dg.schedule(name=f"fetch_run_{slug}_schedule", cron_schedule=spec.fetch_config.schedule_expr, execution_timezone=tz,
               job=job, default_status=DefaultScheduleStatus[attrs.schedule_status])
  def _s(context):
      pk = strategy.partition_key_for(context.scheduled_execution_time, tz)   # today / this hour — NOT the previous partition
      return dg.RunRequest(run_key=f"{spec.feed_number}:{pk}", partition_key=pk)
  ```
- **`sensors/fetch_run_failure_sensor.py`** (`@dg.run_failure_sensor`):
  - jobs that don't start with `fetch_run_` are skipped (`SkipReason`);
  - `list_fetch_runs(correlation_id=run_id, state="running")`, then `close_fetch_run(n, [], abort_reason=f"dagster run {id} failed: {message}"[:2000])`.
- **`jobs/fetch_run_preflight_job.py`:** `select_feeds` (`PreflightConfig(feed_numbers, field_ids, date)`, `DynamicOut`) → `preflight_feed` (`pool="provider:preflight"`, output metadata table) → `collect`, which fails the job if any row failed, like the script's exit code 1.
- **`dagster.yaml`:**
  ```yaml
  run_queue:
    max_concurrent_runs: 10
    tag_concurrency_limits:
      - { key: feed_number, value: { applyLimitPerUniqueValue: true }, limit: 1 }   # concurrency.max_parallel_runs: 1
  concurrency:
    pools: { default_limit: 1 }                                                       # provider:<slug>, provider:preflight
  telemetry: { enabled: false }
  ```

### 4.9 Run metadata (`assets/fetch_run_asset_metadata.py`)

- `fetch_run_number`, `fetch_run_state`, `records_expected` / `landed` / `failed`, `bytes_landed`.
- `fields`: a `TableMetadataValue` with field, live, landed, operation, feed_payload_number, issue.
- `redacted_urls`, `api_calls` (the API inventory) and `config_warnings` (all JSON).

These replace the script's console table and its `run-*.json` / `api-inventory-*.json` files.

### 4.10 Project files

- **`pyproject.toml`:**
  - `requires-python = ">=3.12,<3.14"`
  - deps: `dagster`, `dagster-webserver`, `httpx>=0.27`, `pydantic>=2.7`, `python-dotenv`, `pyyaml`
  - dev group: `dagster-dg-cli`, `pytest`, `respx`, `ruff`
  - `[tool.dg] directory_type = "project"`, `[tool.dg.project] root_module = "farmgrid_feeder"`, `registry_modules = ["farmgrid_feeder.components.*"]`
  - Versions are pinned by `uv lock`.
- **`.env.example`:**
  - `ENVIRONMENT=development`
  - `CONEX_API_BASE_URL`, `FARMGRID_API_BASE_URL` (confirm the ports from each server's `.env`)
  - `API_CA_BUNDLE` (optional, e.g. `../farmgrid-api-server/certs/localhost/localhost.crt`)
  - `METEOBLUE_API_KEY`, `FIELD_IDENTITIES_PATH=./fieldIdentities.json`, `DAGSTER_HOME=./.dagster_home`
- **`.gitignore`:** `.env`, `.dagster_home/`, `.feeder_snapshot.json`, `fieldIdentities.json`, `.venv/`.
- **Local run:**
  1. Start the conex and farmgrid servers.
  2. `uv sync`.
  3. `dg check yaml && dg check defs`.
  4. `dg dev`. It runs the webserver and the daemon, which schedules and sensors need.

---

## 5. Dagster concept coverage

| Concept | Where |
|---|---|
| Components (custom type, Resolvable model, yaml instances, scaffolder, `dg` CLI) | `FetchRunComponent` ×3, `FetchRunOperationsComponent` |
| Definitions / code location | `definitions.py` → `load_from_defs_folder` |
| Asset | one fetch-run asset per feed |
| Partitions | daily (USNO, MeteoBlue), hourly (Open-Meteo); backfill guard per strategy |
| Asset checks | `fetch_run_records_complete`, `fetch_run_landing_target` |
| Job | `fetch_run_<slug>_job`, `fetch_run_preflight_job` |
| Op / DynamicOut | preflight job |
| Schedule | `fetch_run_<slug>_schedule` from conex cron + timezone |
| Sensor | `fetch_run_failure_sensor` (run failure sensor) |
| Resource | `FetchRunResource` (DI container, `EnvVar`) |
| Config | `FetchRunConfig`, `PreflightConfig` |
| Metadata | fields table, counts, API calls, warnings |
| Tags / kinds | provider, feed_number, fetch_method; kind `api` |
| Pools / run concurrency | `provider:<slug>`, tag limit `feed_number`=1 |
| IO manager | not used on purpose: the asset's effect is external writes (`MaterializeResult` only) |

---

## 6. Folder structure: conex-api-server and farmgrid-api-server

`[new]` new, `[mod]` modified, `[gen]` regenerated, `[del]` deleted at cutover.

```
conex-api-server/
├── agent-os/specs/<date-time>-feeder-fetch-run-api/{plan,shape,standards,references}.md     [new]
├── developerDocs/feeder/fetch-run-api.md                                                   [new]
├── docs/openapi-draft.yml                                                                  [mod]
├── docs/schemas/feeder/feeds/listFeedEffectiveConfigs.response.yml                         [new]
├── docs/schemas/feeder/fetchRuns/{fetchRun,upsertFetchRun.request,upsertFetchRun.response,
│        closeFetchRun.request,closeFetchRun.response,listFetchRuns.response}.yml           [new]
├── docs/schemas/internal/feeder/fetchRecords/{createFetchRecords,failFetchRecord}.{request,response}.yml [new]
└── src/
    ├── configs/*/appConfigs/{apiRoutesList.yml,generatedSchemas.ts}                         [gen]
    ├── controllers/index/index.ts                                                          [mod]
    ├── controllers/feeder/feedConfigController.ts                                          [new]
    ├── controllers/feederOps/fetchRunController.ts                                         [new]
    ├── controllers/internal/feederFetchRecordController.ts                                 [new]
    ├── db/models/feeder/feed.ts, db/models/feederOps/{fetchRun,fetchRecord}.ts             [new]
    ├── db/repository/feeder/feedConfigRepository{Interface,.postgres}.ts                   [new]
    ├── db/repository/feederOps/{fetchRun,fetchRecord}Repository{Interface,.postgres}.ts    [new]
    ├── db/services/feeder/feedConfigService{Interface,}.ts                                 [new]
    ├── db/services/feederOps/fetchRunService{Interface,}.ts                                [new]
    ├── db/services/internal/feederFetchRecordService{Interface,}.ts                        [new]
    ├── diSetUp.ts, diSetUpInterface.ts                                                     [mod]
    └── test/{feeder,feederOps,internal}/*.unit.test.ts                                     [new]

farmgrid-api-server/
├── agent-os/specs/<date-time>-feed-payloads-landing-endpoint/{plan,shape,standards,references}.md  [new]
├── developerDocs/api/landingZone/feed-payloads.md                                          [new]
├── docs/openapi-draft.yml                                                                  [mod]
├── docs/schemas/landingZone/feedPayloads/upsertFeedPayload.{request,response}.yml          [new]
├── scripts/feeder/README.md                                                                [mod] deprecated → [del] P6
├── scripts/feeder/{runFeeds.ts,fieldIdentities.example.json,mockPayloads.json}             [del] P6
└── src/
    ├── configs/*/appConfigs/{apiRoutesList.yml,generatedSchemas.ts}                         [gen]
    ├── configs/*/serviceConfigs/service.yml                                                [mod] createFetchRecords, failFetchRecord
    ├── controllers/index/index.ts                                                          [mod]
    ├── controllers/landingZone/feedPayloadController.ts                                    [new]
    ├── lib/conexApiClient.ts                                                               [mod]
    ├── gateways/conex/feederGateway{Interface,}.ts                                         [new]
    ├── gateways/conex/conexGatewayTypes.ts                                                 [mod]
    ├── db/repository/landingZone/feedPayloadRepository.postgres.ts                         [mod] 23505 mapping
    ├── db/services/landingZone/feedLandingService{Interface,}.ts                           [new]
    ├── db/services/landingZone/feedPayloadService.ts                                       [mod] DUPLICATE re-read
    ├── diSetUp.ts, diSetUpInterface.ts                                                     [mod]
    └── test/{fixtures/conexInternal/createFetchRecords.response.json,
              gateways/feederGateway.unit.test.ts, landingZone/feedLandingService.unit.test.ts,
              unit/landingZone/feedPayloadController.unit.test.ts}                          [new]
         test/landingZone/{feedPayloadRepository,feedPayloadService}.unit.test.ts           [mod]
         test/feeder/runFeeds.unit.test.ts                                                  [del] P6
```

---

## 7. State and error matrix

| Situation | Dagster run | Check | conex fetch_run | fetch_record | feed_payload |
|---|---|---|---|---|---|
| Feed not in conex / config fail / backfill blocked | failed | – | none | none | none |
| All fields OK | success | complete ✓, landing_target WARN (until the conex seed is updated) | success | landed ×N | ×N |
| One provider error | success | complete WARN | partial | ×N-1 | ×N-1 |
| Farmgrid DB fails for one field (after retries) | success | WARN | partial | 1 failed | ×N-1 |
| Run closed before POST (409) | success / failed | WARN | partial / failed | – | – |
| All fields fail | failed (after close) | – | failed | 0..N failed | 0 |
| Dagster run killed | failed | – | failed (sensor, abortReason) | as landed | as landed |
| Conex down at open | failed | – | none | none | none |
| Conex down at close | failed | – | running → closed by the sensor; if conex is still down, manual close via curl (known gap) | landed | landed |

---

## 8. Phases

| # | Repo | Work | Done when |
|---|---|---|---|
| P0 | play-dagster | Replace `PLAN.md` with this plan | – |
| P1 | conex | §2 | Unit tests green; `curl` effective-configs returns the 3 feeds; open/close by hand |
| P2 | farmgrid | §3 | Unit tests green; `curl` POST against an open run gives a conex record and a farmgrid payload with equal checksums; a repeat gives `existing`; a closed run gives 409 |
| P3 | play-dagster | Scaffold; constants, types, exceptions, utils, lib, gateways, services + tests | `uv run pytest` green |
| P4 | play-dagster | resource, asset, checks, job, `FetchRunComponent` + scaffolder; only `fetch_runs/usno_rstt_oneday/defs.yaml` | `dg check yaml`, `dg check defs` pass; materializing today gives conex `manual`/`success` with correlation = run id, and N records and payloads |
| P5 | play-dagster | the other 2 yaml instances, schedules, `FetchRunOperationsComponent` (preflight + sensor), `dagster.yaml` | Hourly Open-Meteo runs on its own; a 3-day USNO backfill gives 3 runs; a MeteoBlue backfill is refused; killing a run → conex `failed`; preflight writes nothing |
| P6 | farmgrid | Cutover: stop `runFeeds.ts --schedule` **before** enabling the Dagster schedules; one clean week; then delete the script and its test | No double landing |
| P7 | all | Hardening: a Dagster Entra app registration plus conex `oauthConfigs` and rema workload/binding/grant seeds; secure the public routes; `farmgrid_auth_mode: entra_client_credentials` | No public write routes |

**Order inside P3:**
1. constants, types, exceptions
2. utils
3. lib (http_client, secret_resolver, field_identity_loader, call_log)
4. gateways (conex, farmgrid, providers) + respx tests
5. services: auth → request builder → watermark → config check → fetch run → preflight, each with tests

---

## 9. Python tests (play-dagster)

| Folder / file | Cases |
|---|---|
| `services/test_fetch_run_config_check_service.py` | V1–V17, plus the 7 `checkFeedConfig` cases from `runFeeds.unit.test.ts`; jwt_bearer allowed for manual_input, rejected for api_pull |
| `services/test_fetch_run_request_builder_service.py` | MeteoBlue URL with query params + `apikey` (redacted without it); Open-Meteo; USNO `date` + `dst=true`; float formatting; missing placeholder; encoding |
| `services/test_fetch_run_auth_service.py` | api_key query/header + prefix; basic; none; unsupported |
| `services/test_fetch_run_watermark_service.py` | partition key per strategy (UTC, non-UTC, DST day); windows; `assert_allowed` |
| `services/test_fetch_run_service.py` | fake gateways: success, partial (provider), partial (landing), all failed, config fail opens no run, not-found, backfill guard, close called on an unexpected exception, request_params content, source keys |
| `services/test_fetch_run_preflight_service.py` | no gateway write calls; report rows |
| `gateways/test_conex_fetch_run_gateway.py` | respx: list (camelCase), open created/existing, close, list runs, 5xx retried ×3, 4xx mapped, not retried |
| `gateways/test_farmgrid_feed_payload_gateway.py` | 201 created/existing, 409/400 rejected without retry, 500→500→201 success, transport, payload not in the call log |
| `gateways/test_provider_gateway.py` | 200, 401/403, 500, invalid JSON, timeout, redacted URL |
| `lib/test_*` | secret refs, identities loader, spec loader cache + snapshot fallback, http retry |
| `utils/test_*` | keys and collisions, triggers (schedule/manual/backfill/retry/parent), payload normalise |
| `components/test_fetch_run_component.py` | builds asset + 2 checks + job + schedule for a mocked spec; STOPPED status; non-cron → no schedule; unknown feed → empty Definitions; scaffolder writes the yaml |
| `assets/test_fetch_run_assets.py` | `dg.materialize` with a fake `FetchRunResource`: metadata, check results, `Failure` on failed/config error |
| `schedules/test_fetch_run_schedules.py` | daily → today's key; hourly → the current hour; run_key |
| `sensors/test_fetch_run_failure_sensor.py` | closes running fetch runs with the abort reason; skips non-`fetch_run_` jobs |
| `jobs/test_fetch_run_preflight_job.py` | failures fail the job; writes nothing |
| `test_definitions.py` | the defs folder loads 3 assets, 6 checks, 4 jobs, 3 schedules, 1 sensor, 1 resource |

---

## 10. Verification (end to end)

1. **Unit tests:**
   - conex: `npx jest src/test/feeder src/test/feederOps src/test/internal`
   - farmgrid: `npx jest src/test/landingZone src/test/unit/landingZone src/test/gateways`
   - play-dagster: `uv run pytest`
2. **Definitions:** `dg check yaml && dg check defs`, then `dg list defs` and `dg list components`.
3. **Materialize USNO for today in the UI**, then check:
   ```sql
   -- conex
   SELECT fetch_run_number, trigger, state, records_expected, records_landed, records_failed, correlation_id
     FROM feeder_ops.fetch_runs ORDER BY created_at DESC LIMIT 1;
   SELECT fetch_record_number, source_record_key, state, checksum FROM feeder_ops.fetch_records WHERE fetch_run_id = '<id>';
   -- farmgrid
   SELECT feed_payload_number, fetch_record_id, checksum, state FROM landing_zone.feed_payloads WHERE fetch_run_id = '<id>';
   ```
   Expect `success`, N records and N payloads with equal checksums, and `correlation_id` = the Dagster run id.
4. **Re-execute:** trigger `retry`, `parent_run_id` set, and no duplicates within a run.
5. **Preflight job:** row counts are unchanged in both DBs.
6. **Hourly Open-Meteo schedule:** partition key = that hour.
7. **Terminate a run:** the conex run becomes `failed` with an `abortReason`.
8. **Break one field's latitude in `fieldIdentities.json`:** conex `partial`, Dagster success, `fetch_run_records_complete` WARN.
9. **Add a feed by scaffold:** `dg scaffold defs …FetchRunComponent fetch_runs/test_feed --json-params '{"feed_number": 4113769851, "partition_start": "2026-12-01"}'`. Expect a key-collision suffix and the new asset in `dg list defs`. Then delete it.

---

## 11. Review checklist

1. **Public conex write routes** (fetch-runs open, close and list; effective-configs) until P7.
2. **Server-side checksum** over canonical JSON instead of the raw bytes.
3. **Resetting a `failed` fetch record to `landed`** on retry (§2.5 R6).
4. **Close totals computed on the server**, plus the caller's unlanded failures.
5. **One `FetchRunComponent` yaml per feed.** A new feed is a conex row plus one scaffolded yaml.
6. **Default schedule `STOPPED`** in code; `RUNNING` per yaml; MeteoBlue `STOPPED`.
7. **`partition_start`** 2026-12-01.
8. **Known gap:** conex down at close needs a manual close if the sensor can't reach conex either.
