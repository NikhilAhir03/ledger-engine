# ledger-engine

[![CI](https://github.com/NikhilAhir03/ledger-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/NikhilAhir03/ledger-engine/actions/workflows/ci.yml)

A double-entry payments ledger that stays correct under concurrency, client retries, bank failures and crashes.
Built with **NestJS, TypeScript, PostgreSQL and Kafka**.

```
                       WRITE SIDE                                             READ SIDE
 client ─ POST /transfers ─▶ NestJS API                                  GET /read/accounts/:id/summary
          POST /payouts        │ one Postgres transaction:                GET /read/accounts/:id/daily
          (Idempotency-Key)    │   claim idempotency key                          ▲
                               │   lock accounts (in id order)                    │
                               │   insert transaction + 2 entries         read models (rm_* tables)
                               │   update balances                                ▲
                               │   insert outbox events                           │ idempotent, order-independent
                               ▼                                                  │
                          PostgreSQL ─▶ outbox relay ─▶ Kafka: ledger.events ─▶ projection consumer
                               ▲                         Kafka: ledger.payouts.dlq
                 payout worker │ (saga: reserve → bank → settle / reverse)
```

## Guarantees

| Problem | How it is handled |
|---|---|
| Double spend under concurrency | Row locks (`SELECT ... FOR NO KEY UPDATE`), always taken in account-id order (no deadlocks) |
| Overdraft | Checked in code **and** enforced by a `CHECK` constraint |
| Promised money being spent | A hold reserves it: every debit checks `available = balance - held`, and the `CHECK` constraint covers held money too |
| Unbalanced books | Deferred constraint trigger: the entries of every transaction must sum to 0 at commit |
| Client retries / double clicks | `Idempotency-Key` header: the stored response is replayed, the same key with a different body is rejected (422) |
| Lost or phantom events (dual write) | Transactional outbox: events are written in the same DB transaction as the money movement, then relayed to Kafka |
| Kafka outage | The API does not depend on Kafka. Events wait in the outbox and are published when the broker is back |
| Bank failures during payouts | Saga with retries (exponential backoff + jitter), compensation and a dead-letter topic |
| Duplicate or out-of-order events | Consumers dedupe on event id inside the same transaction as their updates; projections only add, so order does not matter |
| Process crash at any point | Every step is a database transaction or an idempotent retry; verified by killing the API with `kill -9` under load |
| Unauthenticated access | API keys (`API_KEYS`), compared in constant time; health checks and metrics stay open |
| One client touching another client's money | Accounts have an owner; a client key can only read and debit its own accounts, and only an admin key can use system accounts |
| Mixing currencies | A transaction never mixes currencies; a conversion is two postings through per-currency fx accounts, rounded down |
| Tables growing forever | Hourly cleanup of expired idempotency keys and old published events; a retry after expiry gets 409, never a second execution |
| Float rounding | Money is stored as `BIGINT` minor units (paise) |

The tests below run in CI on every push, against real Postgres and a real Kafka-compatible broker.

## Run it

Requirements: Node.js 22.15 or newer, Docker.

```bash
docker compose up -d --wait   # Postgres 16 + Redpanda (Kafka API)
npm install
npm run migrate
npm run start:dev             # API on http://localhost:3000
```

In a second terminal:

```bash
npm run race-test         # 600 concurrent requests: no double spend, retries deduplicated
npm run payout-test       # payout saga: success, flaky bank, rejection, bank down, lost response
npm run projection-test   # read models through Kafka, redelivery, rebuild
npm run maintenance-test  # retention cleanup, late retries are refused
npm run fx-test           # currency conversion, rounding, concurrent opposite conversions
npm run load-test         # throughput and latency, then consistency checks
```

These tests start their own API instance from the compiled code:

```bash
npm run build
npm run permissions-test   # runs next to a started API (own port)
npm run hold-test          # payment holds on two replicas: races, expiry, half-way failures, kill -9 (own ports)
npm run fx-feed-test       # exchange-rate feed against a local stub (own port)
npm run shutdown-test      # SIGTERM with 300 requests in flight (own port)
npm run crash-test         # stop `npm run start:dev` first: it needs port 3000 to start and kill the API itself
```

No `.env` file is needed: the defaults match `docker-compose.yml`. To change something, copy `.env.example` to `.env`.
The same commands work in PowerShell, bash and zsh; CI runs the tests on Linux and on Windows.

Look at the events in Kafka:

```bash
docker compose exec kafka rpk topic consume ledger.events -n 5 -o start
```

## API

```bash
# create an account
curl -X POST localhost:3000/accounts -H 'content-type: application/json' -d '{"name":"alice","currency":"INR"}'

# deposit = transfer from the "world" account (amounts are in paise)
curl -X POST localhost:3000/transfers -H 'content-type: application/json' -H 'idempotency-key: dep-1' \
  -d '{"fromAccountId":"00000000-0000-4000-8000-000000000001","toAccountId":"<alice>","amount":10000,"currency":"INR"}'

# payout to an external destination (asynchronous: 202 now, result later)
curl -X POST localhost:3000/payouts -H 'content-type: application/json' -H 'idempotency-key: po-1' \
  -d '{"accountId":"<alice>","amount":2500,"currency":"INR","destination":"upi:alice@okbank"}'
curl localhost:3000/payouts/<payoutId>

# payment hold: reserve now, let the payee take the money later, in one or several parts
curl -X POST localhost:3000/holds -H 'content-type: application/json' -H 'idempotency-key: hold-1' \
  -d '{"fromAccountId":"<alice>","toAccountId":"<shop>","amount":3000,"currency":"INR","expiresInSeconds":86400}'
curl -X POST localhost:3000/holds/<holdId>/captures -H 'content-type: application/json' -H 'idempotency-key: cap-1' \
  -d '{"amount":2000,"final":true}'
```

| Method | Path | Purpose |
|---|---|---|
| POST | `/accounts` | Create an account |
| GET | `/accounts/:id` | Balance, held and available amount (write side, strongly consistent) |
| GET | `/accounts/:id/entries` | Last 100 ledger entries |
| POST | `/transfers` | Move money between two accounts (needs `Idempotency-Key`) |
| POST | `/fx-transfers` | Convert between accounts of different currencies (needs `Idempotency-Key`) |
| POST | `/holds` | Reserve money for a payee (needs `Idempotency-Key`) |
| GET | `/holds/:id` | Hold status: `ACTIVE`, `CAPTURED`, `RELEASED` or `EXPIRED` |
| POST | `/holds/:id/captures` | Move held money to the payee; `final` gives the rest back (needs `Idempotency-Key`) |
| POST | `/holds/:id/release` | Give the rest of a hold back to the payer |
| GET / PUT / DELETE | `/fx-rates`, `/fx-rates/:base/:quote` | List rates; set or remove a rate (admin) |
| POST | `/fx-rates/refresh` | Fetch the rate feed now (admin) |
| GET | `/system-accounts/:kind/:currency` | The `world`, `payouts-clearing` or `fx` account of a currency (admin) |
| POST | `/payouts` | Start a payout (needs `Idempotency-Key`), returns 202 |
| GET | `/payouts/:id` | Payout status: `RESERVED`, `SETTLED` or `REVERSED` |
| POST | `/payouts/:id/retry` | Hand a parked payout back to the worker (admin) |
| GET | `/read/accounts/:id/summary` | Balance, held and available amount and totals from the read model (eventually consistent) |
| GET | `/read/accounts/:id/daily` | Credits and debits per day |
| GET | `/read/status` | Read-side lag and a consistency check against the ledger |
| GET | `/fake-bank/payments/:payoutId` | What the simulated bank saw for a payout; used by the tests (admin) |
| GET | `/health/live`, `/health/ready` | Liveness, and readiness (database reachable) |
| GET | `/metrics` | Prometheus metrics |

## Authentication and permissions

`API_KEYS` is a comma-separated list. Each entry is one of:

| Entry | Meaning |
|---|---|
| `<secret>` | **Admin key**: full access, including system accounts, exchange rates and `/read/status` |
| `<client>:<secret>` | **Client key**: only the accounts that client owns |

```bash
API_KEYS=root-secret,alice:alice-secret,bob:bob-secret npm run start:dev
curl -H 'Authorization: Bearer alice-secret' localhost:3000/accounts/<id>     # or: -H 'X-API-Key: alice-secret'
```

What a client key can do:

- create accounts (they belong to that client) and read them: balance, entries, read model, payouts;
- move money **out of its own accounts only**: transfers, conversions, payouts and holds. Paying *into* someone else's account is allowed;
- capture or release the holds that pay **into** its accounts. The payer can see such a hold but not end it;
- nothing on other clients' accounts: reads answer `404` (as if the account did not exist), writes answer `403`;
- nothing on system accounts. Deposits debit the `world` account, so only an admin key can make them.

Idempotency keys are private per client: two clients can use the same key without seeing each other's responses.
`/health/*` and `/metrics` need no key. Without `API_KEYS` the API is open and every caller is admin, which keeps
local development simple; the test scripts send the key from `API_KEY`.

## Currencies and conversion

Every account has one currency, and a transaction never mixes currencies. System accounts exist per currency and
are created on first use: `world:<CUR>` (deposits and settled payouts), `payouts-clearing:<CUR>` and `fx:<CUR>`.

```bash
# admin: 1 INR buys 0.012 USD (each direction has its own rate)
curl -X PUT localhost:3000/fx-rates/INR/USD -H 'content-type: application/json' -d '{"rate":"0.012"}'

# convert Rs 500.00 from an INR account into a USD account -> $6.00
curl -X POST localhost:3000/fx-transfers -H 'content-type: application/json' -H 'idempotency-key: fx-1' \
  -d '{"fromAccountId":"<inr account>","toAccountId":"<usd account>","amount":50000}'
```

A conversion is two postings in one database transaction, each balanced in its own currency:

```
sender (INR)  ->  fx:INR            50000 paise
fx:USD        ->  receiver (USD)      600 cents
```

- The `fx:<CUR>` balances are the house's position: how much of each currency was bought and sold.
- The converted amount is computed with exact decimal arithmetic in PostgreSQL and **rounded down** to a whole
  minor unit, so rounding never creates money. Amounts worth less than one minor unit are rejected.
- Currencies with a different number of decimals are handled (Rs 100.00 at 1.8 becomes 180 yen).
- All four accounts are locked up front in id order, so opposite conversions running at the same time cannot deadlock.
- Rates come from an admin (`PUT /fx-rates/...`) or from the rate feed below.

### Exchange-rate feed

```bash
FX_FEED_URL=frankfurter FX_FEED_CURRENCIES=INR,USD,EUR FX_FEED_SPREAD_BPS=50 npm run start:dev
```

- `frankfurter` selects the public [Frankfurter](https://frankfurter.dev) API: European Central Bank reference rates,
  free, no API key. They are published once per working day, so this is a daily reference rate, **not a live market quote**.
  Any URL with `{base}` and `{quotes}` placeholders that answers in the same format works too.
- Rates are refreshed at startup and every hour; `POST /fx-rates/refresh` (admin) fetches immediately.
- `FX_FEED_SPREAD_BPS` takes a margin off every rate (50 = 0.5 %).
- A rate set by hand is **pinned**: the feed does not overwrite it until it is deleted (`DELETE /fx-rates/:base/:quote`).
- If the feed is down or sends nonsense, the previous rates stay. A feed rate older than `FX_RATE_MAX_AGE_HOURS`
  (default 96, to cover weekends) is refused, so a dead feed can never make the system convert at an old price.

`fx-feed-test` checks all of this against a local stub. CI also calls the real public feed once per run with the
same parsing code; that step is allowed to fail, because a third-party outage should not break the build.

## Payment holds

A hold reserves money on the payer's account without moving it, the way a card authorization does. The payee takes
the money later (capture), in one or several parts, or gives it back (release). What nobody takes in time expires.

```
POST /holds ──▶ ACTIVE ──┬─ capture of the full rest, or a capture with "final": true ─▶ CAPTURED
   payer: held + amount  ├─ release by the payee ─────────────────────────────────────▶ RELEASED
                         └─ expires_at passed, closed by the expiry worker ────────────▶ EXPIRED
```

An account has three amounts: `balance` (the sum of its entries), `held` (the open part of its active holds) and
`available = balance - held`. Everything that takes money out of an account checks `available`.

- **A hold is not a posting.** It writes no ledger entries; each capture is one ordinary ledger transaction with the reference `hold:<id>:capture`.
- **Only the payee captures or releases.** If the payer could release, a hold would guarantee nothing.
- **A capture after `expires_at` is refused (`409`)**, even if the worker has not closed the hold yet and even if the capture arrived in time but had to wait for a lock. The database clock decides, read after the hold row is locked.
- **The worker runs in every replica** (`HOLD_EXPIRY_POLL_MS`). Each hold is closed in its own transaction under a row lock, so it is closed once, and one hold that cannot be closed does not stop the others.
- **Lock order:** first the hold row, then the accounts in id order. Every code path keeps it, which is what prevents deadlocks.
- **Lifetime:** `expiresInSeconds` (1 second to 30 days), otherwise `HOLD_DEFAULT_TTL_SECONDS`.

After the first rolling deploy of this feature, run `npm run rebuild-read-model` once. While old and new replicas run
side by side, an old one can take a hold event from Kafka and ignore it, because it does not know the type yet.
`GET /read/status` shows this as `mismatchedAccounts`. The write side is not affected: the `CHECK` constraint stops an
old replica from spending held money.

## Data retention

A background job runs every hour (`MAINTENANCE_INTERVAL_MS`) and deletes:

- idempotency keys older than `IDEMPOTENCY_RETENTION_HOURS` (default 24);
- published outbox events older than `OUTBOX_RETENTION_DAYS` (default 7), except `ledger.posted` and `hold.*`.

The `ledger.posted` and `hold.*` rows are the event log the read models are rebuilt from, so they are kept; they grow with the ledger itself.
A retry that arrives after its idempotency key expired is refused with `409`: the unique key on the transaction,
payout or hold still prevents a second execution.

## Events

| Event | Topic | Emitted when |
|---|---|---|
| `ledger.posted` | `ledger.events` | Every posting (the accounting fact; read models are built from this) |
| `transfer.completed` | `ledger.events` | A transfer request succeeded |
| `fx.converted` | `ledger.events` | A currency conversion succeeded |
| `payout.reserved` / `payout.settled` / `payout.reversed` | `ledger.events` | Payout state changes |
| `hold.created` / `hold.captured` / `hold.released` / `hold.expired` | `ledger.events` | Hold state changes; `heldDelta` is what the event adds to the payer's held amount |
| `payout.dead_lettered` | `ledger.payouts.dlq` | Retries were exhausted and the payout was refunded |
| `payout.needs_reconciliation` | `ledger.payouts.dlq` | The bank's answer is unknown; a person has to look |

Message format: `{ "eventId": "42", "type": "ledger.posted", "occurredAt": "...", "data": { ... } }`.
Delivery is at-least-once, so consumers must dedupe on `eventId`.

## Payout saga

```
POST /payouts ──▶ [tx] user → clearing (reserve) + payout RESERVED + outbox event            → 202
                         │
payout worker ── claims due payouts with a lease (FOR UPDATE SKIP LOCKED, locked_until)
     │
     ├─ bank.send() OK ..............▶ [tx] clearing → world   SETTLED
     ├─ permanent error .............▶ [tx] clearing → user    REVERSED   (compensation)
     ├─ transient error, tries left .▶ next attempt after backoff · 2^n, with jitter
     └─ transient error, no tries left ▶ ask the bank for the payment status
            ├─ PAID      ▶ settle (only the response was lost; the money did go out)
            ├─ NOT_FOUND ▶ reverse + dead-letter event
            └─ unknown   ▶ park for manual reconciliation + dead-letter event (money stays in clearing)
```

| Failure | Handling |
|---|---|
| Bank timeout / 503 | Retry with exponential backoff and jitter (`PAYOUT_MAX_ATTEMPTS`, `PAYOUT_BACKOFF_BASE_MS`) |
| Bank paid but the response was lost | The bank call is idempotent on the payout id, and the status is checked before giving up, so a paid payout is never refunded |
| Worker crashes mid-call | The lease expires and another worker retries; settle/reverse re-check the status under a row lock, so they happen once |
| Several workers | `FOR UPDATE SKIP LOCKED` claims; DB locks are never held across the network call |

### The bank

The worker talks to the bank through the `BankClient` interface. Two implementations exist:

| | When | What it is |
|---|---|---|
| `FakeBankClient` | default (`BANK_URL` not set) | The simulated bank inside the API process. Nothing extra to start |
| `HttpBankClient` | `BANK_URL` is set | A bank behind HTTP, the way a real payment provider is reached |

The HTTP client signs every request (HMAC-SHA256 over timestamp and body), sends the payout id as `Idempotency-Key`,
and has a timeout that must be shorter than the payout lease. A `4xx` answer is a refusal and leads to a refund;
`5xx`, `429`, timeouts and dropped connections are retried; `401`/`403` are treated as *our* problem and never cause a refund.

The **mock bank** (`npm run start:bank`, port 4000) is the other side: a separate service that verifies the
signature, deduplicates on the idempotency key and keeps its payments in its own tables. For a lost response it really
pays and then drops the connection. The Docker and Kubernetes setups run it as its own container, so those CI jobs
exercise the whole path over the network.

**When the bank is down:** the payout is retried; when the retries are used up and the bank cannot even be asked
for the status, the payout is parked (`payout.needs_reconciliation` on the dead-letter topic) and the money stays
reserved. It is neither lost nor refunded blindly. Once the bank is back, an operator calls
`POST /payouts/:id/retry` and the payout settles, paid exactly once. `bank-outage-test` stops the bank container and checks exactly this.

There is no integration with a real payment provider: that needs a merchant account. A provider client would
implement the same two methods as `HttpBankClient`.

## Read side (CQRS)

`rm_account_balances` and `rm_account_daily` are written only by the projection consumer: balances and totals from
`ledger.posted` events, held amounts from `hold.*` events.

- **Idempotent**: the event id goes into `processed_events` in the same transaction as the updates. A redelivered event changes nothing.
- **Order-independent**: every update is an addition, so events may arrive in any order and from any partition.
- **Rebuildable**: `npm run rebuild-read-model` drops the read models and replays the event log. It is safe while the consumer is running.
- **Checkable**: `GET /read/status` reports the lag and how many accounts differ from the ledger (must be 0 once the lag is 0).

`projection-test` proves the first three: it publishes every event a second time and expects an identical read model, then rebuilds and expects it again.

## Run everything in Docker

```bash
docker compose --profile app up -d --build --wait   # builds the image, runs migrations, starts the API on :3000 and the mock bank
```

The image is a two-stage build (compile, then production dependencies only), runs as the non-root `node` user,
has a health check on `/health/ready` and shuts down cleanly on `SIGTERM` (in-flight work is finished first).
CI builds this image and runs the tests against the container.

## Deploy to Kubernetes

`deploy/k8s` contains Kustomize manifests: a `base` for any cluster and an overlay for a local [kind](https://kind.sigs.k8s.io) cluster.

```bash
kind create cluster --config deploy/k8s/overlays/kind/cluster.yaml
docker build -t ledger-engine:local . && kind load docker-image ledger-engine:local
kubectl apply -k deploy/k8s/overlays/kind
kubectl -n ledger rollout status deployment/ledger-engine

API_KEY=kind-key PAYOUT_MAX_ATTEMPTS=4 npm run test:e2e:cluster   # the API is on http://localhost:3000
```

What the manifests set up:

- **The mock bank as its own Deployment**, reached by the API over HTTP.
- **Two API replicas** behind one Service. The payout worker, outbox relay and read-model consumer run in every
  replica; they coordinate through `FOR UPDATE SKIP LOCKED`, leases and the Kafka consumer group.
- **Migrations as an init container**, guarded by a database advisory lock so replicas that start together do not collide.
- **Readiness and liveness probes**, rolling updates with `maxUnavailable: 0`, a `preStop` pause so in-flight requests
  finish, and a PodDisruptionBudget.
- **Hardened pods**: non-root user, read-only root filesystem, no privilege escalation, all capabilities dropped.
- Configuration and credentials in a Secret (the base contains development values; replace them).

CI creates a kind cluster on every push, deploys these manifests, runs the tests through the Service, checks that
both replicas served requests, performs a rolling restart and verifies the data again.

The in-cluster PostgreSQL and Redpanda are single-node and meant for development. For a cloud environment use a
managed PostgreSQL and Kafka and change `DATABASE_URL` and `KAFKA_BROKERS`; that part has not been deployed or tested here.

## Load test

`npm run load-test` drives the API with 50 connections, then checks that no request failed, the books balance
and the read side caught up. CI runs it twice on every push. Numbers from the run of commit `dfdf384` (13 Dec 2026):

**Tracing off (the default configuration)**

| Scenario | Requests/s | p50 | p97.5 | p99 | Failed |
|---|---:|---:|---:|---:|---:|
| Balance reads | 6,822 | 6 ms | 12 ms | 14 ms | 0 |
| Transfers between random accounts | 664 | 72 ms | 119 ms | 148 ms | 0 |
| Transfers out of one hot account | 248 | 214 ms | 303 ms | 317 ms | 0 |

**Tracing on, 1 % of requests sampled**

| Scenario | Requests/s | p50 | p97.5 | p99 | Failed |
|---|---:|---:|---:|---:|---:|
| Balance reads | 4,736 | 9 ms | 17 ms | 20 ms | 0 |
| Transfers between random accounts | 856 | 55 ms | 90 ms | 127 ms | 0 |
| Transfers out of one hot account | 296 | 173 ms | 231 ms | 257 ms | 0 |

Read side: about 20,000 events per run went through outbox, Kafka and the consumer. Fewer than 300 were still in
flight when the write load stopped, and all of them were applied within 0.8 s.

How to read this:

- It is **one API process on a shared 4-core GitHub runner**, together with PostgreSQL, Kafka, Prometheus, Grafana,
  Jaeger and the load generator. Treat the numbers as a floor. They vary between runs by 20 % or more: in this run
  transfers were faster *with* tracing, which is noise, not an effect. Every CI run publishes its own tables in the job summary.
- Tracing has a real cost on cheap requests: balance reads lose about a third of their throughput even at 1 % sampling,
  because every request still passes through the instrumentation. That is why tracing is off by default.
- A transfer is about a dozen SQL statements in one transaction, so the single Node.js process is the limit.
  The API keeps no state in memory, so more instances can run side by side (the Kubernetes setup runs two).
- The hot-account scenario is the worst case for row locks: every transfer waits for the same account row.
  That is the price of never overdrawing an account.
- These tables caught a regression during development: a global NestJS interceptor that only renamed trace spans
  cut read throughput by roughly a third, with tracing switched off. The renaming now happens inside the tracing hook.

## Crash recovery

`npm run crash-test` runs 10 transfer clients and 4 payout clients against the API and kills it with `SIGKILL`
three times: in the middle of database transactions, bank calls and Kafka batches. Clients behave like real ones:
they repeat a request with the same `Idempotency-Key` until they get an answer. After the last restart the test checks:

| Check | Why it holds |
|---|---|
| Every acknowledged transfer and payout exists exactly once | A request is one database transaction; a retry with the same key replays the stored answer |
| Balances are exact: `payer = funding - transfers - settled payouts` | Nothing was lost and nothing was applied twice |
| No payout is stuck | A payout claimed by a killed worker is picked up again when its lease expires |
| A settled payout was paid by the bank exactly once; a reversed payout was never paid | The bank call is idempotent on the payout id, and the bank is asked before a refund |
| No event was lost and the read model equals the ledger | A batch the relay sent but could not mark is sent again; the consumer skips the duplicates |

This test found a real bug during development: two concurrent payouts of the same account deadlocked,
because the account row was locked with `FOR UPDATE` after the payout insert had taken a key-share lock on it.
The fix (`FOR NO KEY UPDATE`) and a regression test are in the repository.

## Graceful shutdown

On `SIGTERM` the API stops its workers, stops accepting requests, finishes the requests it already has,
closes the database pool and exits. `npm run shutdown-test` sends `SIGTERM` while 300 transfers are in flight and
checks that the process exits on its own, that no request is answered with a server error, and that every
acknowledged transfer was applied.

The load test found a real bug here: the database pool used to be closed in the first shutdown phase. Requests
that were still running then failed, and a query that was waiting for a connection at that moment never returned,
so the process did not exit at all. The pool is now closed in the last phase, a waiting query times out
(`PG_POOL_CONNECTION_TIMEOUT_MS`), and a deadline (`SHUTDOWN_TIMEOUT_MS`, 25 s) ends the process if a shutdown ever gets stuck.

## Observability

```bash
docker compose --profile observability up -d --wait
npm run observability-check     # verifies the whole chain below
```

- Grafana dashboard: http://localhost:3001/d/ledger-engine (no login needed)
- Prometheus: http://localhost:9090

| Metric | What it tells you |
|---|---|
| `http_request_duration_seconds` | Request rate, latency percentiles and status codes per route |
| `ledger_transfers_total{result}` | Transfers committed vs answered from the idempotency store |
| `holds_total{action}`, `holds_active` | Holds created, captured, released and expired, and how many are open |
| `outbox_unpublished_events`, `outbox_oldest_unpublished_age_seconds` | Outbox backlog. This is the alert for "Kafka is down or the relay is stuck" |
| `outbox_published_events_total{topic}` | Events published; anything on the dead-letter topic deserves a look |
| `payout_bank_calls_total{outcome}`, `payouts_finalized_total{status}` | Bank health and payout results, including `NEEDS_RECONCILIATION` |
| `ledger_fx_transfers_total{pair}`, `fx_feed_last_success_timestamp_seconds`, `fx_feed_failures_total` | Conversions per currency pair, and whether the rate feed is alive |
| `payouts_in_flight` | Payouts reserved but not finished; should return to 0 |
| `projection_events_total{result}` | Read-model consumer throughput and skipped duplicates |
| `pg_pool_connections{state}` | Pool saturation (`waiting` > 0 means requests queue for a connection) |

Request counters are incremented after the database transaction commits, so a rolled-back request is never counted.
CI checks that Prometheus scrapes the API and that every query used by the dashboard returns data.

## Distributed tracing

A request does not end when the HTTP response is sent: its events travel through the outbox and Kafka to the
consumer, and a payout is finished later by the worker. OpenTelemetry tracing follows all of it in **one trace**:

```
POST /payouts ─ SQL statements                                   (API request)
  ├─ outbox publish ─ projection apply                           (relay → Kafka → consumer)
  └─ payout attempt ─ SQL statements                             (worker, later)
       └─ outbox publish ─ projection apply
```

How the trace survives the asynchronous hops:

- the trace context of the request is stored with each outbox row and with the payout row;
- the relay continues it and puts it into the Kafka message headers; the consumer picks it up from there;
- the payout worker continues the trace of the request that created the payout, for every attempt.

```bash
docker compose --profile observability up -d --wait
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 npm run start:dev
npm run tracing-check          # sends a transfer and a payout, then verifies their traces in Jaeger
```

Jaeger UI: http://localhost:16686. Tracing is off unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set; sampling uses the
standard `OTEL_TRACES_SAMPLER` variables (CI samples 1 % plus every request that arrives with a sampled `traceparent`).

## Configuration

Everything is set through environment variables (or a `.env` file). All of them are optional.

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | `postgres://ledger:ledger@localhost:5432/ledger` | PostgreSQL connection |
| `PORT` | `3000` | HTTP port of the API |
| `PG_POOL_MAX` | `20` | Database connections per API process |
| `PG_POOL_CONNECTION_TIMEOUT_MS` | `10000` | How long a request may wait for a free connection |
| `SHUTDOWN_TIMEOUT_MS` | `25000` | Deadline for a graceful shutdown |
| `API_KEYS` | empty (open API) | Admin keys `<secret>` and client keys `<client>:<secret>`, comma separated |
| `KAFKA_ENABLED` | `true` | `false` runs with PostgreSQL only (events stay in the outbox) |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated broker list |
| `KAFKA_REPLICATION_FACTOR` | `1` | Replication factor of the topics the API creates |
| `KAFKA_SESSION_TIMEOUT_MS` | `30000` | How fast the consumer group replaces a dead consumer |
| `OUTBOX_POLL_MS` | `500` | How often the relay looks for new events |
| `PAYOUT_WORKER_ENABLED` | `true` | `false` stops this instance from processing payouts |
| `PAYOUT_POLL_MS` | `250` | How often the worker looks for due payouts |
| `PAYOUT_MAX_ATTEMPTS` | `5` | Bank calls per payout before giving up |
| `PAYOUT_BACKOFF_BASE_MS` / `PAYOUT_BACKOFF_MAX_MS` | `1000` / `60000` | Exponential backoff between attempts |
| `PAYOUT_LEASE_SECONDS` | `30` | How long a worker holds a payout while calling the bank |
| `PAYOUT_BANK_TIMEOUT_MS` | `10000` | Timeout of one bank call; must be shorter than the lease |
| `HOLD_DEFAULT_TTL_SECONDS` | `604800` | Lifetime of a hold that does not ask for one (7 days) |
| `HOLD_EXPIRY_POLL_MS` | `1000` | How often expired holds are closed (`0` = never on this instance) |
| `BANK_URL` | empty (in-process bank) | Base URL of a bank reached over HTTP |
| `BANK_API_SECRET` | `dev-bank-secret` | Shared secret for signing bank requests |
| `MOCK_BANK_PORT` | `4000` | Port of the mock bank service |
| `FAKE_BANK_TRANSIENT_RATE` | `0` | Share of simulated bank calls that fail at random (0 to 1) |
| `FX_FEED_URL` | empty (feed off) | `frankfurter`, or a URL with `{base}` and `{quotes}` |
| `FX_FEED_CURRENCIES` | `INR,USD,EUR` | Currencies the feed keeps rates between |
| `FX_FEED_SPREAD_BPS` | `0` | Margin taken off every feed rate, in basis points |
| `FX_FEED_INTERVAL_MS` | `3600000` | How often the feed is fetched |
| `FX_RATE_MAX_AGE_HOURS` | `96` | Feed rates older than this are refused (`0` = no limit) |
| `MAINTENANCE_INTERVAL_MS` | `3600000` | How often old rows are cleaned up (`0` = never) |
| `IDEMPOTENCY_RETENTION_HOURS` | `24` | How long idempotency keys are kept |
| `OUTBOX_RETENTION_DAYS` | `7` | How long published events (except `ledger.posted` and `hold.*`) are kept |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty (tracing off) | Where traces are sent, e.g. `http://localhost:4318` |
| `OTEL_SERVICE_NAME` | `ledger-engine` | Service name shown in the trace viewer |

`npm run docs-check` fails in CI if the code reads a variable, or serves a route, that this README does not mention.

## Design decisions

- **Pessimistic row locks instead of SERIALIZABLE with retries.** Simpler to reason about; the cost is lower throughput on one very hot account (measured by the load test).
- **`FOR NO KEY UPDATE`, not `FOR UPDATE`.** Only the balance changes, and this mode does not block the key-share locks taken by foreign-key checks.
- **Batch projection.** The consumer applies up to 500 events per transaction: it claims the event ids, sums the effect per account in memory and writes each row once, in sorted order.
- **Outbox polling instead of change data capture.** No extra infrastructure. Reading the Postgres WAL (Debezium) would cut latency and polling load.
- **At-least-once delivery plus idempotent consumers** instead of Kafka transactions. The consumer writes to Postgres, so the dedupe has to live there anyway.
- **Orchestrated saga instead of choreography.** One worker owns the payout state, which makes retries, timeouts and compensation explicit and testable.
- **Check the bank before compensating.** After a transient failure the bank may have paid; refunding blindly would lose money. The remaining gap is a request that is still in flight at the bank when the status is checked; a real integration needs the bank to expire or cancel it.
- **Read models in the same database, in separate tables.** Enough to show the pattern; in production they would move to their own store.
- **Rebuild replays the `ledger.posted` and `hold.*` rows of the outbox table.** That is why the cleanup job never deletes them.
- **A hold is a column, a payout reservation is a posting.** The payout money has left the customer's account and waits in clearing. Held money still belongs to the payer, so the balance and the statement must not change until a capture.

Not in scope, because each needs an account with a third party: an integration with a real payment provider (the bank is a mock service behind the same HTTP client), live market exchange rates (the feed delivers daily reference rates), and a deployment to a real cloud (the Kubernetes setup is tested on a local cluster).

## Roadmap

- [x] Double-entry schema, transfers API
- [x] Idempotency keys, concurrency test in CI
- [x] Transactional outbox and Kafka relay
- [x] Payout saga: leases, backoff, compensation, dead-letter topic
- [x] Read models from Kafka events: idempotent consumer, rebuild
- [x] Observability: Prometheus metrics, health checks, Grafana dashboard
- [x] Distributed tracing across the outbox, Kafka and the payout worker
- [x] Load test and crash-recovery test (`kill -9` under load)
- [x] Container image, tested in CI
- [x] API-key authentication, per-client permissions and retention cleanup
- [x] Multiple currencies, conversion and an exchange-rate feed
- [x] Bank as a separate HTTP service, outage handling with operator retry
- [x] Kubernetes manifests (two replicas), deployed and tested in CI
- [x] Payment holds: partial captures, release, expiry worker
