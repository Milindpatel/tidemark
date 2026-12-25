# tidemark

**tidemark** is a small time-series database and alerting engine written from scratch in TypeScript. It accepts metrics in the Prometheus exposition format and keeps recent data in an in-memory head block, one open chunk per series, protected by a CRC-framed write-ahead log. It compresses samples with Gorilla delta-of-delta and XOR encoding, flushes sealed chunks to PostgreSQL, and answers a sizeable subset of PromQL through a Prometheus-compatible HTTP API. Background workers compact small chunks and enforce retention, and a stateful rule evaluator drives alerts through pending → firing → resolved, with state that survives restarts. Every layer is implemented here (codec, WAL, inverted index, query parser and evaluator, alert state machine), so the interesting decisions can be read in the code.

![status](https://img.shields.io/badge/tests-80%20passing-5fd3b8) ![node](https://img.shields.io/badge/node-22-339933) ![license](https://img.shields.io/badge/license-MIT-blue)

## Features

- **Gorilla compression.** Integer-millisecond timestamps use delta-of-delta with four variable-width buckets, and values use XOR against the previous value, reusing the previous leading/trailing-zero window. A steady scrape interval with an unchanged value costs about 2 bits per sample. On the demo workload (noisy counters, histograms and gauges) storage is about 2.6 bytes per sample against 16 raw.
- **Crash-safe ingestion.** An append is acknowledged only after its batch is written to the WAL in one write followed by `fdatasync`. When the WAL is replayed, torn or corrupt tails are detected (length check plus CRC32) and truncated. A crash at any point during a flush loses nothing and double-counts nothing (see [Durability](#durability-model)).
- **Ordering semantics.** Out-of-order samples are rejected. Re-sending an identical sample is an idempotent no-op, and a conflicting value at an existing timestamp is rejected. Samples too far in the future are refused. Every rejection is reported per sample with a reason.
- **PromQL subset.** The engine supports:
  - selectors with `=`, `!=`, `=~` and `!~` (fully anchored regexes), range selectors and `offset`
  - `rate`, `irate` and `increase` with Prometheus's extrapolation and counter-reset handling, plus `delta`
  - `*_over_time`, `histogram_quantile`, `absent`, `clamp*`, math functions, `time()`, `vector()`, `scalar()` and `timestamp()`
  - aggregations (`sum`, `avg`, `min`, `max`, `count`, `stddev`, `stdvar`, `topk`, `bottomk`, `quantile` and `group`) with `by` or `without`
  - arithmetic and comparison operators with `bool`, `on()` / `ignoring()` one-to-one matching, and the set operators `and`, `or` and `unless`
- **Prometheus-compatible HTTP API.** `/api/v1/query`, `/query_range`, `/series`, `/labels`, `/label/:name/values`, `/alerts` and `/rules` return the same response shapes as Prometheus.
- **Inverted postings index.** Equality matchers are answered by intersecting sets smallest-first, other matchers filter the narrowed candidates, and the absent-label-equals-empty semantics follow Prometheus.
- **Query planning.** The data for every selector is fetched once for the whole query window. Each step then slices the series with binary search, so a range query never re-reads storage per step. Points per series, samples loaded and series per selector are all limited.
- **Compaction and retention workers.** Runs of consecutive small chunks are rewritten into full-size chunks inside one transaction. Workers claim series with `FOR UPDATE SKIP LOCKED`, so you can run as many replicas as you like.
- **Alerting.** Rule features:
  - `for` and `keep_firing_for`, label and annotation templates (`{{ $labels.x }}`, `{{ $value | humanizePercentage }}`)
  - repeat notifications for alerts that stay firing
  - a synthetic `ALERTS{alertname,alertstate}` series
  - per-rule health reporting
  - alert state persisted in PostgreSQL, so `for` timers are not reset by a restart
  - an Alertmanager-style webhook notifier with ordered delivery, retries and exponential backoff
- **Self-monitoring.** tidemark serves `/metrics` and scrapes itself into its own TSDB, so the dashboard and alert rules can watch the engine using the engine.
- **Live dashboard.** A dependency-free page with SVG charts, hover tooltips, an alert and rule-health table, TSDB statistics and a query explorer that shows execution stats.
- **Two run modes.** `STORE=postgres` is durable. `STORE=memory` needs no dependencies and is meant for trying it out.

## Architecture

```mermaid
flowchart LR
    subgraph Clients
        LG[loadgen / exporters]
        UI[dashboard / Grafana]
        WH[webhook receiver]
    end

    subgraph tidemark server
        API[Fastify HTTP API]
        EXP[exposition parser]
        subgraph TSDB
            WAL[(WAL segments<br/>CRC32 framed)]
            HEAD[head block<br/>open Gorilla chunk per series]
            IDX[postings index]
        end
        ENG[PromQL engine<br/>lexer, parser, evaluator]
        RULES[rule evaluator<br/>pending, firing, resolved]
        SELF[self-scrape]
    end

    subgraph PostgreSQL
        SER[(series)]
        CH[(chunks bytea)]
        AS[(alert_state)]
    end

    W1[compaction worker 1]
    W2[compaction worker N]

    LG -- POST /api/v1/write --> API --> EXP --> HEAD
    HEAD -- fdatasync before ack --> WAL
    HEAD -- periodic flush --> CH
    HEAD --- IDX
    UI -- query / query_range --> API --> ENG
    ENG -- select --> HEAD
    ENG -- select --> CH
    RULES --> ENG
    RULES --> AS
    RULES -- notify --> WH
    SELF --> HEAD
    W1 -- FOR UPDATE SKIP LOCKED --> CH
    W2 -- FOR UPDATE SKIP LOCKED --> CH
    API --> SER
```

**Write path.** `POST /api/v1/write` → parse → normalise labels → resolve or create series ids (`INSERT … ON CONFLICT … RETURNING`, de-duplicated while in flight) → _synchronous critical section_: check ordering, append one WAL record batch and `fdatasync`, then apply to the head chunks. The critical section contains no `await`, so concurrent requests on the single-threaded event loop cannot interleave inside it.

**Flush.** Every open chunk is sealed, the WAL rotates to a new segment, and the sealed chunks are written to PostgreSQL in one transaction. Old segments are deleted only after the commit. While the write is in flight its chunks stay queryable in the head.

**Read path.** `QueryEngine` walks the AST, gathers each selector's time window, and asks the TSDB for the data once. The TSDB resolves matchers through the postings index, reads the overlapping chunks from PostgreSQL, adds the head's sealed and open chunks, then decodes and merges them, de-duplicating timestamps that appear in more than one source.

### Durability model

| Crash point                                     | What survives                     | Why                                                                 |
| ----------------------------------------------- | --------------------------------- | ------------------------------------------------------------------- |
| Before the WAL write                            | Sample was never acknowledged     | Client retries; duplicates are idempotent                           |
| After the WAL `fdatasync`                       | Sample                            | WAL replay re-applies it to the head                                |
| Torn WAL write                                  | Everything before the torn record | Length and CRC mismatch → segment truncated at the last good record |
| During the flush transaction                    | Everything                        | Rolled back; old WAL segments still on disk and replayed            |
| After the flush commit, before segment deletion | Everything, no duplicates         | Replay skips samples at or before each series' persisted `max_t`    |

## Tech stack

- **Runtime:** Node.js 22, TypeScript 6 (strict, `noUncheckedIndexedAccess`), ES modules
- **HTTP:** Fastify 5
- **Storage:** PostgreSQL 16 (`bytea` chunks, `jsonb` labels, advisory-locked migrations), local WAL files
- **Validation:** Zod 4 for configuration and the rules file
- **Tests:** Vitest 5. Unit tests run against an in-memory store; integration tests run against a real PostgreSQL
- **Tooling:** ESLint 10 + typescript-eslint, Prettier, GitHub Actions, Docker / Compose

## Quick start

### Option A: Docker Compose (PostgreSQL, server, 2 workers, load generator)

```bash
docker compose up --build
open http://localhost:9464
```

The load generator backfills 2 hours of synthetic traffic (3 services × 3 instances, with request counters, a latency histogram and CPU gauges). Every 20 minutes `checkout-0` has a 6-minute incident, so `HighErrorRatio` and `SlowRequestsP99` go pending and then fire.

### Option B: local Node, no database

```bash
npm install
npm run dev:memory                      # server on :9464, in-memory store
npm run loadgen -- --backfill 1h        # in a second terminal
open http://localhost:9464
```

### Option C: local Node + PostgreSQL

```bash
npm install
cp .env.example .env                    # adjust DATABASE_URL if needed
createdb tidemark
npm run build
set -a; . ./.env; set +a
npm start                               # server
npm run worker                          # optional: standalone compaction worker(s)
npm run loadgen -- --backfill 1h
```

### Try some queries

```bash
# instant query
curl -s localhost:9464/api/v1/query --data-urlencode \
  'query=histogram_quantile(0.99, sum by (service, le) (rate(http_request_duration_seconds_bucket[5m])))'

# range query
curl -s localhost:9464/api/v1/query_range --data-urlencode 'query=sum by (service) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s)-3600))" --data-urlencode "end=$(date +%s)" --data-urlencode step=60

# push your own samples (exposition format; timestamp in ms is optional)
printf 'room_temperature_celsius{room="lab"} 21.5\n' | curl -s --data-binary @- -H 'content-type: text/plain' localhost:9464/api/v1/write

curl -s localhost:9464/api/v1/alerts
curl -s localhost:9464/api/v1/status/tsdb
```

Because the responses use the Prometheus API shape, you can add tidemark to Grafana as a _Prometheus_ data source pointing at `http://localhost:9464` and use it for queries within the supported subset.

## Testing

```bash
npm run lint          # ESLint + Prettier check
npm run typecheck     # includes the tests
npm run build
npm test              # unit + integration (80 tests)
npm run bench -- 6    # ingest/compression/query benchmark on 6h of the demo workload
```

The integration tests need PostgreSQL. They connect to `TEST_DATABASE_URL` (by default the local `tidemark_test` database as the `postgres` user, matching `.env.example`) and recreate its `public` schema. CI starts a `postgres:16` service container.

What is covered:

- **Codec:** round-trips across every delta-of-delta bucket, NaN, ±Inf and −0 checked bit for bit, pre-epoch timestamps, randomized fuzzing, snapshotting an encoder mid-stream, and compression bounds.
- **WAL:** replay order, torn-tail truncation followed by clean appends, CRC corruption, and segment rotation and cleanup.
- **TSDB:**
  - out-of-order, duplicate and conflicting samples
  - chunk cutting and merged head + store reads
  - crash recovery without `close()`
  - the commit-then-crash window, with no double counting
  - flush retry while the store is down
  - concurrent creation of the same series
  - every matcher type
- **Engine:**
  - `rate` gives exact values on linear counters, and `increase` and `irate` handle counter resets
  - aggregations, `topk` label retention, one-to-one matching with `on`, comparison filters and `bool`, set operators
  - many-to-many errors, `histogram_quantile`, `*_over_time`, `offset`, `absent`, range stepping and resolution limits
- **Alerting:** rule validation, templates, the full pending → firing → resolved lifecycle, silent drop of pending alerts, `keep_firing_for`, state restore across restarts, the `ALERTS` series, and rule health when a query fails.
- **PostgreSQL:** concurrent migrations, concurrent series creation, results identical across a restart, and retention.
- **Compaction:** results unchanged after compaction, three concurrent workers splitting 40 series with no series compacted twice, and unsettled or already-full chunks left untouched.
- **HTTP:** ingest outcomes, line-numbered parse errors, Prometheus response shapes (GET and form POST), error types, metadata endpoints, webhook delivery with a 503 then a successful retry, alert state persisted in PostgreSQL, flush, stats and `/metrics`.

### Benchmark (2-vCPU CI-class VM, `npm run bench -- 6`)

| metric                                                            | value                                                    |
| ----------------------------------------------------------------- | -------------------------------------------------------- |
| series / samples                                                  | 162 / 233,442                                            |
| ingest throughput (WAL fsync off)                                 | ~275k samples/s                                          |
| stored size                                                       | 2.6 bytes/sample (6.2× smaller than raw 16-byte samples) |
| p99-latency range query (6h, 1-minute step, 142k samples decoded) | ~80 ms                                                   |

## Design decisions and trade-offs

- **PostgreSQL as the chunk store.** Storing chunks as `bytea` rows indexed by `(series_id, max_t, min_t)` gives transactions, backups, replication and `SKIP LOCKED` work distribution for free, and keeps the storage engine small enough to read. The cost is per-row overhead and no mmap. A dedicated block format, such as Prometheus's 2-hour immutable blocks with their own index, would be faster at scale.
- **Every flush seals every open chunk.** This keeps WAL truncation trivial: once a flush commits, the segments before it hold nothing that isn't in the store. The price is small chunks when the flush interval is short, which is exactly what the compaction worker repairs. The alternative, Prometheus-style WAL checkpointing of only the open chunks, is listed in the roadmap.
- **Synchronous WAL I/O on the event loop.** `writeSync` + `fdatasync` per request keeps the acknowledgement semantics obvious and the critical section free of `await`. Each request batch costs one fsync, so throughput comes from clients batching (the exposition format already does). `WAL_FSYNC=never` exists for benchmarks.
- **Series ids come from the store.** `getOrCreateSeries` uses `ON CONFLICT DO UPDATE … RETURNING`, so ids are stable across restarts and replicas without a separate id allocator, and concurrent creations of the same series collapse to a single row.
- **Duplicate-tolerant reads.** Chunk merging de-duplicates timestamps, so overlap between in-flight head chunks and freshly committed store chunks, or WAL replay after a commit, can never produce double samples.
- **Prometheus semantics where it matters.** Rates are extrapolated the same way, windows are left-open `(t-range, t]`, lookback is 5m, regexes are anchored, absent labels equal `""`, a selector needs a non-empty matcher, and comparisons keep the metric name unless `bool` is used. Matching these lets existing dashboards and alert rules port over unchanged.
- **One-to-one vector matching only.** `group_left` / `group_right` are rejected at parse time with a clear error rather than half-implemented.
- **The dashboard is static HTML.** No build step and no framework: it talks only to the public API, which keeps it honest as an API client.

## Project layout

```
src/
  tsdb/        gorilla.ts (codec) · wal.ts · postings.ts (index) · tsdb.ts (head + flush + select) · store.ts · pg-store.ts
  query/       lexer.ts · parser.ts · ast.ts · engine.ts · functions.ts (rate, histogram_quantile, …) · duration.ts
  alerting/    rules.ts · evaluator.ts · store.ts · notifier.ts
  worker/      compactor.ts · main.ts
  ingest/      exposition.ts
  api/         app.ts
  demo/        workload.ts · loadgen.ts · bench.ts
  db/          migrations.ts
public/        index.html (dashboard)
rules/         default.json
test/          unit/ · integration/
```

## Roadmap

See the open issues titled _Feature idea: …_ for detailed proposals. In short:

- Prometheus remote-write (snappy + protobuf) ingestion so real Prometheus servers and agents can ship to tidemark
- Recording rules that write their results back as new series
- Subqueries (`rate(x[5m])[1h:1m]`) and `group_left` / `group_right` many-to-one matching
- A decoded-chunk LRU cache and query result caching for dashboards
- WAL checkpointing of open chunks, to avoid tiny chunks without relying on compaction
- Downsampled rollup tiers (5m and 1h) chosen automatically for long-range queries

## License

MIT. See [LICENSE](LICENSE).
