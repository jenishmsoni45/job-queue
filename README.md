# Multi-tenant durable job queue

A job queue written in Go on Postgres, for a platform where many shops share the same workers. If one shop floods the queue, the other shops shouldn't notice. The workload is modelled on Shopify: a local mock sends signed webhooks and serves a rate-limited Admin API.

- **Fair:** the dispatcher shares workers between shops with weighted deficit round robin (DRR), and each shop has a concurrency cap, a rate limit and a backlog limit.
- **No lost jobs:** workers hold leases, and a worker that lost its lease can't write its result.
- **At least once:** a job can run more than once, so handlers must be idempotent. The idempotency helper (`internal/idem`, `run.Step`, `run.Tx()`) makes repeated runs harmless. It doesn't stop them.

**Status:** the queue, the crash tests and the Black Friday experiment are built (phases 1 to 5). The console, the dead-letter API and the metrics endpoints are not built yet: `console/` is a placeholder page. A sharded version is designed but not started. See [`docs/phases.md`](docs/phases.md).

## Results

### Black Friday: one shop sends 100 times its normal load

Ten shops send 20 jobs a second each. Then shop 1 sends 2,000 a second for 5 minutes. The table shows the worst p99 queue wait that any of the other nine shops saw in any 10-second window of the spike.

| Run | First come, first served (FIFO) | Fair scheduling (DRR) | Strict target |
|---|---|---|---|
| [17:18](bench/results/20261114T171845Z/report.md) | 160.0 s | 387.6 ms | missed |
| [18:53](bench/results/20261114T185301Z/report.md) | 170.4 s | 88.2 ms | met |
| [19:20](bench/results/20261114T192016Z/report.md) | 162.1 s | 253.5 ms | missed |

![p99 queue wait per 10-second window, FIFO and DRR](bench/results/20261114T192016Z/blackfriday.svg)

- **What holds:** with FIFO the quiet shops wait minutes. With DRR their worst wait stayed under 0.4 s in all three runs, and in all six runs every completed job changed its order exactly once.
- **What doesn't hold yet:** my target was at most twice a shop's normal p99 plus 100 ms, about 190 ms, in every window. Only one run of three met it. The last run missed in a single window of a single shop. I left the target as it was.

All runs are from 2026-11-14 on one Apple M4 laptop with 5 CPUs for Docker, so the absolute numbers belong to that machine.

### Chaos: killing workers and restarting Postgres

Each run queues 2,000 jobs, then kills and pauses workers, restarts Postgres and breaks its connections on a seeded schedule.

- The last two batches of 100 runs passed 100 of 100, with no job lost ([9 November](bench/results/chaos/20261109T163222Z/summary.md), [14 November](bench/results/chaos/20261114T210113Z/summary.md)).
- The [first batch](bench/results/chaos/20261109T043816Z/summary.md) passed 98 of 100. Every job completed in the two failed runs too; what failed was the harness's own check that traffic went through Toxiproxy.
- After a worker was killed, its jobs were claimed again within 32.0 s, against a target of 35 s.

## How it works

```mermaid
flowchart LR
  MS["mockshop<br/>simulated Shopify"] -- "signed webhooks" --> API["api<br/>enqueue, dedupe,<br/>backlog limit"]
  APP["app or loadgen"] -- "POST /v1/jobs" --> API
  API --> PG[("Postgres<br/>jobs, shop state")]
  WK["workers"] -- "ask for a job" --> DSP["dispatcher<br/>DRR or FIFO, caps,<br/>rate limits, reaper"]
  DSP -- "claim with SKIP LOCKED" --> PG
  WK -- "heartbeats, fenced results" --> PG
  WK -- "tag order, idempotency key" --> MS
```

1. **Enqueue.** One transaction checks the dedupe key and the shop's backlog limit, then writes the job. A shop at its limit gets a 429 with `Retry-After`; other shops aren't affected.
2. **Claim.** Workers ask the dispatcher for work. It picks a shop with DRR and claims a job under a 30 s lease.
3. **Run.** The worker renews its leases with one batched heartbeat. If the Admin API answers 429, the job waits without using up an attempt, and its shop pauses.
4. **Finish.** The result is written only if the job is still leased to that worker with the same claim number. Otherwise it is thrown away.
5. **Recover.** The reaper makes jobs with expired leases runnable again.

[`docs/architecture.md`](docs/architecture.md) has the detailed diagrams.

## Key decisions

| Decision | Why | What it costs |
|---|---|---|
| One central dispatcher (D-002) | Fairness is exact and can be tested as a pure function | Every claim takes an extra hop, and claims pause while leadership moves |
| Concurrency caps checked in the claim SQL, not in memory (D-002) | Two dispatchers at once can make scheduling unfair, but can't break a cap | More work in each claim |
| A claim number separate from the attempt count (D-004) | A throttled job can run again without using up a retry, and stale workers are still fenced off | Two counters to explain |
| Postgres's clock for every lease (D-003, D-036) | A worker with a wrong clock can't hold or lose a lease by mistake | A database call for every lease decision |
| A backlog limit per shop (D-007) | Only the shop that floods gets rejected | No global limit yet |
| Postgres as the queue (D-008, D-015) | Enqueue, dedupe and limits commit together | One primary is the ceiling, and it isn't measured yet |

[`docs/decisions.md`](docs/decisions.md) has all 61, with the options I turned down.

## What broke

- **Fair scheduling was slower than FIFO at first** (D-058 to D-060). In the first full run the quiet shops waited 78 to 93 s. Right after the flood, Postgres's table statistics were out of date, so it picked query plans that read the whole backlog to find one job. It took three rounds of measuring and fixing: the claim query, the dispatcher's snapshot, then the claim's update. Tests now build that stale state and check the plans.
- **An open step hid its job from the queue** (D-047). A foreign key took a row lock that clashed with `FOR UPDATE SKIP LOCKED`, so a job whose worker had stalled inside a step was silently skipped. Fix: `FOR NO KEY UPDATE`.
- **A dispatcher that lost its lock won it straight back** (D-040). It reconnected within milliseconds, so the healthy standby never took over. Now it waits first.

## Run it

You need:

- Docker Desktop, running
- Node.js (the version in [`console/.nvmrc`](console/.nvmrc)) and npm, for `make lint`, `make audit` and `make console`
- `make`, `git` and `curl`

Go is not needed on the host. Every Go command runs in a tools container (`tools/Dockerfile`, D-021).

### Commands

| Command | What it does |
|---|---|
| `make up` | Build and start the stack, and wait until every service is healthy |
| `make down` | Stop and remove the project's containers (volumes are kept) |
| `make test` | Go tests with `-race`, run in the tools container next to Postgres |
| `make lint` | `gofmt`, golangci-lint, and the console typecheck |
| `make audit` | govulncheck and `npm audit` |
| `make console` | Typecheck and build the placeholder console page |
| `make stack-check` | `make up`, check every service and run one job through the stack, then `make down` |
| `make chaos` | 100 seeded chaos runs, then the crash-recovery scenario; results in `bench/results/chaos/` |
| `make chaos-one` | Replay one chaos run: `CHAOS_SEED=<n> make chaos-one` |
| `make chaos-smoke` | The 3-run chaos smoke that CI runs; results in `.cache/chaos-results/` |
| `make bench` | The Black Friday experiment, FIFO then DRR; results, chart and report in `bench/results/<timestamp>/` |
| `make ci` | Everything CI runs, except the chaos smoke |

The first `make` copies `.env.example` to `.env`. Both hold local dummy values only.

### Chaos runs

The chaos targets run on a separate Compose project, `jobqueue-chaos`, with [`docker-compose.chaos.yml`](docker-compose.chaos.yml) on top of the normal file (design §18, D-042). That stack has its own Postgres volume and publishes no ports, so it never touches the `make up` stack or its data, and the targets remove it, volume included, when they end. Its workers and dispatcher reach Postgres through Toxiproxy.

The harness runs in the `chaos` container. That is the only service that mounts the Docker socket, and only under the `chaos` profile (D-025). It acts only on the `worker-1`, `worker-2` and `postgres` containers of the chaos project. Each `make chaos` starts from a fresh random seed, which it prints and records; `CHAOS_BASE_SEED=<n> make chaos` repeats a batch (D-046). A full `make chaos` takes a while and keeps Docker busy.

### The Black Friday experiment

`make bench` runs the experiment in design §17 on another separate Compose project, `jobqueue-bench`, with [`docker-compose.bench.yml`](docker-compose.bench.yml) on top (D-053). Every process reads [`bench/blackfriday.json`](bench/blackfriday.json), the one config both runs share. For each scheduler, FIFO and then DRR, the bench stack starts from a fresh database; `loadgen` sends the seeded, open-loop load, and the bench runner waits for every accepted job and exports the run. Then it writes `summary.json`, `report.md` (PASS or FAIL for NFR-9, NFR-11 and NFR-12, and a check that the two runs differ only in the scheduler) and `blackfriday.svg`. It exits 1 if any check fails. [`bench/README.md`](bench/README.md) lists the files. Stop `make up` first, since the two stacks would compete for CPU. A run takes a while and keeps Docker busy.

## Services

`make up` starts Postgres 16, Toxiproxy, Prometheus, a one-shot `migrate`, the three `queued` roles (`api`, `dispatcher`, and two `worker` processes) and `mockshop`. The `queued` roles read the shops and job kinds from [`config/shops.json`](config/shops.json); `api` seeds the database from it at startup. Settings come from the environment and are listed in [`cmd/queued/main.go`](cmd/queued/main.go); for example, `QUEUED_SCHEDULER=fifo make up` starts the dispatcher with FIFO instead of DRR. Published ports listen on `127.0.0.1` only:

- `api`: <http://127.0.0.1:8080/healthz>, plus `POST /v1/jobs` (with an optional `dedupe_key`), `POST /v1/jobs/batch`, `GET /v1/jobs/{id}` and the webhook receiver, `POST /webhooks/shopify` (design §11.1)
- `mockshop`: <http://127.0.0.1:8090/healthz>, the Admin API (`POST /admin/api/mock/shops/{shop}/orders/{order_id}/tags`) and its mutation log (`GET /mock/v1/mutations?shop=`) (design §12)
- Prometheus: <http://127.0.0.1:9090>. For now it scrapes only itself.

`mockshop` reads the same config file. In `config/shops.json` each shop gets one `orders/create` webhook a second (D-054), which becomes an `order.tag` job, and an Admin API bucket of 40 calls leaking 2 a second (D-010). These are settings.

## Layout

```
cmd/         queued (api, dispatcher, worker, migrate, healthcheck), mockshop, loadgen, bench
internal/    api (with the webhook receiver), dispatcher, queue (handler API and worker), idem
             (idempotency helper), lease, store, config, clock, testkinds, httpserver, migrate;
             pgtest and queuetest (test helpers); scheduler (DRR and FIFO), admission (the
             backlog limit); webhook (HMAC), mockshop (the Shopify simulation), adminapi (its
             client), handlers (order.tag); loadgen (the bench load), bench (analysis, report, chart)
migrations/  embedded SQL, applied in order by `queued migrate`
console/     placeholder page, React + TypeScript (Vite)
tests/       compose checks, invariants (Q1 basic, Q2, Q3, Q4, Q5, Q7, Q8, idempotency helper,
             backlog counter), adversarial (skewed worker clocks, replay storms, two
             dispatchers, tampered and malformed webhooks), chaos (the harness, its config and
             Toxiproxy links), testdata
scripts/     stack check, the chaos runner and the bench runner
config/      shops and job kinds (shops.json), Prometheus config
tools/       the tools image
bench/       the Black Friday config (blackfriday.json) and results; chaos results (bench/results/chaos/)
docs/        requirements, architecture, design, decisions, phases
```

## How it was built

I designed this and reviewed each phase; AI tools helped with the implementation.

## Docs

- [`docs/requirements.md`](docs/requirements.md): what the queue must do, and how each requirement is checked
- [`docs/architecture.md`](docs/architecture.md): diagrams
- [`docs/design.md`](docs/design.md): how it works
- [`docs/decisions.md`](docs/decisions.md): every decision and why
- [`docs/phases.md`](docs/phases.md): the build plan and acceptance criteria
