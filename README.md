# ledger-engine

A double-entry payments ledger that stays correct under concurrency, retries and crashes.
Built with **NestJS, TypeScript, PostgreSQL and Kafka**.

```
 client ──POST /transfers (Idempotency-Key)──▶ NestJS API
                                                 │ one Postgres transaction:
                                                 │  claim idempotency key
                                                 │  lock accounts (ordered, FOR UPDATE)
                                                 │  insert transaction + 2 entries
                                                 │  update balances
                                                 │  insert outbox event
                                                 ▼
                                            PostgreSQL ──▶ Outbox relay (SKIP LOCKED) ──▶ Kafka: ledger.events
```

## Guarantees

| Problem | How it's handled |
|---|---|
| Double spend under concurrency | Row locks with `SELECT ... FOR UPDATE`, taken in id order (no deadlocks) |
| Overdraft | Checked in code **and** enforced by a `CHECK` constraint |
| Unbalanced books | Deferred constraint trigger: every transaction's entries must sum to 0 at commit |
| Client retries / double clicks | `Idempotency-Key` header; stored response is replayed, mismatched body → 422 |
| Lost or phantom events (dual write) | Transactional outbox in the same DB transaction, relayed to Kafka |
| Bank failures during payouts | Saga with retries, compensation and a dead-letter topic (see below) |
| Float rounding | Money is `BIGINT` minor units (paise) |

## Run it

```bash
docker compose up -d          # Postgres 16 + Redpanda (Kafka API)
cp .env.example .env && export $(cat .env | xargs)
npm install
npm run migrate
npm run start:dev
BASE_URL=http://localhost:3000 npm run race-test   # 600 concurrent requests, must PASS
```

## API

```bash
# create accounts
curl -X POST localhost:3000/accounts -H 'content-type: application/json' -d '{"name":"alice","currency":"INR"}'

# deposit = transfer from the world account
curl -X POST localhost:3000/transfers -H 'content-type: application/json' -H 'idempotency-key: dep-1' \
  -d '{"fromAccountId":"00000000-0000-4000-8000-000000000001","toAccountId":"<alice>","amount":10000,"currency":"INR"}'

curl localhost:3000/accounts/<id>
curl localhost:3000/accounts/<id>/entries

# payout to an external destination (async: 202, then poll)
curl -X POST localhost:3000/payouts -H 'content-type: application/json' -H 'idempotency-key: po-1' \
  -d '{"accountId":"<alice>","amount":2500,"currency":"INR","destination":"upi:alice@okbank"}'
curl localhost:3000/payouts/<payoutId>
```

## Roadmap (one milestone per week)

- [x] **W1** Schema, double-entry invariants, transfers API
- [x] **W2** Idempotency keys + concurrency race test in CI
- [x] **W3** Transactional outbox + Kafka relay
- [x] **W4** Payout saga: reserve → call bank → settle / compensate, with leases, exponential backoff + jitter, and a dead-letter topic
- [ ] **W5** CQRS: Kafka consumer that builds a read model (daily statements, account history) with idempotent consumption; event replay
- [ ] **W6** Observability: OpenTelemetry traces across API → DB → Kafka, Prometheus metrics, Grafana dashboard
- [ ] **W7** Chaos + load: k6 load test (TPS, p50/p99 charts in this README), kill the relay mid-batch and prove no event is lost
- [ ] **W8** Deploy: Dockerfile, Terraform (AWS RDS + MSK or ECS), docs/adr/ decision records

## Payout saga (Week 4)

```
POST /payouts ──▶ [tx] user → clearing (reserve) + payout RESERVED + outbox payout.reserved   → 202
                         │
PayoutWorker ── claim due payouts with a lease (FOR UPDATE SKIP LOCKED, locked_until)
     │
     ├─ bank.send() OK ............▶ [tx] clearing → world   SETTLED   payout.settled
     ├─ permanent error ...........▶ [tx] clearing → user    REVERSED  payout.reversed       (compensation)
     ├─ transient, attempts left ..▶ next_attempt_at = now + backoff·2^n ± jitter
     └─ transient, attempts used up ▶ ask bank getStatus()
            ├─ PAID      ▶ settle (response was lost, the money did go out)
            ├─ NOT_FOUND ▶ reverse + ledger.payouts.dlq: payout.dead_lettered
            └─ unknown   ▶ park for manual reconciliation + DLQ alert (money stays in clearing)
```

| Failure | Handling |
|---|---|
| Bank timeout / 503 | Retry with exponential backoff and jitter (`PAYOUT_MAX_ATTEMPTS`, `PAYOUT_BACKOFF_BASE_MS`) |
| Bank paid but response lost | Bank call is idempotent on payout id; before giving up, status is checked so a paid payout is never refunded |
| Worker crashes mid-call | Lease (`locked_until`) expires and another worker retries; finalize re-checks status under a row lock, so settle/reverse happens once |
| Two workers | `FOR UPDATE SKIP LOCKED` claims; never hold DB locks across the network call |

The clearing account must always return to 0: every reserved rupee is either settled or reversed.

Test all paths (happy, flaky, rejected, bank down, lost ack):
```bash
PAYOUT_MAX_ATTEMPTS=4 PAYOUT_BACKOFF_BASE_MS=100 npm run start:dev
BASE_URL=http://localhost:3000 npm run payout-test
```

## Design decisions (move these into `docs/adr/` as you go)

- **Pessimistic locks instead of SERIALIZABLE retries**: simpler to reason about for hot accounts; trade-off is lower throughput on a single hot account (W7 should measure this).
- **Outbox polling instead of CDC**: no extra infra; a later ADR can compare it with Debezium or logical replication.
- **At-least-once to Kafka**: consumers dedupe on `eventId`.
- **Orchestrated saga (not choreography)**: one worker owns payout state, which makes retries, timeouts and compensation explicit and testable.
- **Check status before compensating**: after a transient failure the bank may have paid; refunding blindly would lose money.
