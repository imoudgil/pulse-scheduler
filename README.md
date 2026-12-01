# pulse-scheduler

A fault-tolerant, distributed job orchestrator in Go. It runs active/standby scheduler replicas elected through
etcd (or an in-process election), keeps durable state in PostgreSQL 16 (or an equivalent in-memory store), and
executes jobs on a pool of workers. It guarantees **zero lost jobs and exactly-once final commits** across leader
crashes, network partitions (split-brain), worker crashes and lossy networks.

Exactly-once applies to the *commit*, not to *execution*. Execution is at-least-once, and every duplicate
execution is fenced off before it can commit.

```
             SubmitJob / GetJob / CancelJob                    RegisterWorker / Heartbeat / PollAssignments / AckResult
 clients ───────────────────────────────┐            ┌──────────────────────────────────────────────── workers (N)
                                        ▼            ▼                                                  bounded pool,
                         ┌─────────────────────────────────────┐  ┌──────────────────────────────┐      heartbeats,
                         │ scheduler-1  (LEADER, token T)      │  │ scheduler-2  (STANDBY)       │      graceful drain
                         │  admission · long-poll dispatch ·   │  │  campaigns; NOT_LEADER +     │
                         │  lease sweeper · retry/DLQ          │  │  leader hint for writes      │
                         └──────────────┬──────────────────────┘  └──────────────┬───────────────┘
                     every write carries│token T                                 │ campaign
                                        ▼                                        ▼
                         ┌─────────────────────────────┐           ┌─────────────────────────────┐
                         │ PostgreSQL 16 (store)       │           │ etcd (election)             │
                         │ pulse_fence(T): reject T <  │           │ lease-backed leader key;    │
                         │ current_fencing_token       │           │ token = key create revision │
                         └─────────────────────────────┘           └─────────────────────────────┘
```

## Correctness model

| Invariant | Mechanism |
|---|---|
| **No split-brain corruption** | Each leadership term carries a monotonic fencing token: the etcd leader key's create revision, or a counter in the memory elector. Every leader→store mutation runs in one transaction that starts with `SELECT pulse_fence($token)`. That verifies `current_fencing_token <= $token` atomically, and bumps it for a new term. A deposed ("zombie") leader's writes fail with `ErrStaleFencingToken` and it steps down immediately. |
| **Exactly-once commit** | `CompleteAttempt` only accepts the attempt that currently owns an **unexpired** lease (`attempt_id` + owner + expiry + fencing token). Replaying an already-committed outcome returns `duplicate=true`; anything else is `LEASE_EXPIRED`. Postgres enforces one `SUCCEEDED` attempt per job with a unique partial index. |
| **Idempotent submission** | `idempotency_key` is mandatory and has a unique index (`INSERT … ON CONFLICT DO NOTHING`). Replays return the original job (`created=false`). The same key with a different payload fails with `DUPLICATE_IDEMPOTENCY_KEY`. Replays are never rejected by backpressure. |
| **Explicit FSM** | `PENDING → LEASED → RUNNING → SUCCEEDED \| FAILED_RETRYABLE → PENDING \| DEAD_LETTER`, plus `CANCELLED` from any non-terminal state and `LEASED → FAILED_RETRYABLE` (lease expired before start). Every hop is validated by `model.ValidateTransition`. Multi-hop changes, e.g. `RUNNING → FAILED_RETRYABLE → DEAD_LETTER`, are applied hop by hop. Postgres re-validates every hop in the `jobs_enforce_fsm` trigger. CHECK constraints keep lease and finish columns consistent with the status. |
| **No lost jobs** | Leases expire. The leader's sweeper reaps expired `LEASED`/`RUNNING` jobs to `FAILED_RETRYABLE`, then either re-queues them with **full-jitter exponential backoff**, uniform in `[0, min(maxBackoff, base·2^attempt)]`, or routes them to `DEAD_LETTER` once `max_attempts` is exhausted. Renewal and reaping are atomic per row, so they can never both win. |
| **Backpressure** | Admission is bounded (`MaxBacklog` non-terminal jobs, giving `QUEUE_FULL`/HTTP 429). Per-worker in-flight capacity is enforced inside the claim transaction (worker row `FOR UPDATE`), and every poll response is capped by `MaxAssignmentsPerPoll`. |

Lock order in every Postgres transaction is `fencing_state → workers → jobs → job_attempts`, which rules out deadlocks.
The claim path uses `SELECT … FOR UPDATE SKIP LOCKED` on the partial index `(status, available_at)`.

## Layout

```
proto/scheduler.proto        canonical SchedulerService contract (7 RPCs)
pkg/api/                     typed HTTP/2 (h2c) + JSON transport mirroring the proto 1:1, failover-aware client
migrations/001_init.sql      PostgreSQL 16 schema: tables, CHECKs, FSM trigger, monotonic fencing trigger, pulse_fence()
internal/model/              Job/Attempt/Lease/WorkerInfo/FencingToken, FSM validator, sentinel errors
internal/election/           Elector interface; etcd (concurrency.Election) and memory (ForceExpire/Partition/Heal hooks)
internal/store/              Store interface; postgres.go (pgx/v5) and memory.go (same invariants); storetest conformance suite
internal/dispatcher/         leadership loop, fencing step-down, admission, long-poll dispatch, sweeper, backoff
internal/worker/             bounded pool, heartbeats/lease renewal, ack retries, graceful drain, simulated executor
internal/telemetry/          Prometheus metrics, OpenTelemetry span hooks, slog JSON logger
internal/cluster/            in-process multi-node harness over real loopback HTTP/2 (tests and chaos)
internal/chaos/              fault-injecting transport + 1,000-job chaos simulation
cmd/scheduler, cmd/worker    runnable binaries (/healthz, /readyz, /statusz, /metrics, SIGINT/SIGTERM shutdown)
chaos/                       docker-compose chaos stack + run_chaos.py driver
```

**Transport.** `protoc` was available but `protoc-gen-go`/`protoc-gen-go-grpc` were not, so the RPC layer is a typed
HTTP/2 cleartext + JSON transport. Every RPC is `POST /pulse.v1.SchedulerService/<Method>`, using proto field names,
base64 bytes, RFC 3339 timestamps and enum names as strings. Errors use an `{code, message, leader_hint}` envelope.
`make proto` generates gRPC stubs into `pkg/api/pb/` once the plugins are installed. Servers also accept HTTP/1.1
(`curl`, the Python driver). Note that int64 fields are emitted as JSON numbers; protojson parsers accept these.

## Running

```bash
make build                                   # bin/scheduler, bin/worker
bin/scheduler --store=memory --elector=memory --listen=:8080 &     # single-node dev mode
bin/worker --scheduler-endpoints=http://127.0.0.1:8080 --concurrency=8 &

curl -s localhost:8080/pulse.v1.SchedulerService/SubmitJob \
  -d '{"idempotency_key":"order-42","type":"sim","payload":"eyJzbGVlcF9tcyI6IDV9"}'
curl -s localhost:8080/statusz      # {"node_id":"…","leader":true,"fencing_token":1}
```

HA mode:

```bash
--store=postgres --postgres-dsn=postgres://… --elector=etcd --etcd-endpoints=http://etcd:2379
```

Every flag has a `PULSE_*` environment variable equivalent; see `--help`. Key knobs:

- `--election-ttl` (5s) and `--lease-ttl` (15s)
- `--sweep-interval` (250ms)
- `--retry-base` (500ms) and `--retry-max` (1m)
- `--max-backlog` (100k)
- Worker: `--concurrency`, `--drain-timeout`

`--elector=memory` seeds its election from the store's current fencing token. That keeps a restarted single replica
on Postgres from issuing tokens older than ones the store has already seen.

Postgres sessions default to `idle_in_transaction_session_timeout=5s` and `statement_timeout=30s` (see the audit
below). Override either via DSN parameters; keep the idle timeout ≤ the election TTL.

| Target | What it does |
|---|---|
| `make vet` / `make test` / `make test-race` / `make cover` | Static checks and suites. External backends are opt-in via `PULSE_POSTGRES_DSN` / `PULSE_ETCD_ENDPOINTS`. |
| `make chaos-sim` | In-process chaos simulation (below). |
| `make chaos-local` | Multi-process chaos against local Postgres + etcd (`run_chaos.py --mode local`). |
| `make docker` / `make chaos` | Build images; run the Docker chaos stack (`run_chaos.py --mode docker`). |
| `make proto` | Generate gRPC stubs (requires `protoc-gen-go` and `protoc-gen-go-grpc`). |

## Test suite

`go build ./...` and `go test -race ./...` need no external services. The PostgreSQL and etcd suites run when
`PULSE_POSTGRES_DSN` / `PULSE_ETCD_ENDPOINTS` are set; CI provides both as service containers. Every package with
goroutines runs `goleak.VerifyTestMain`.

None of the core concurrency is mocked: tests use the real memory store, real elector TTLs, real clocks, real
loopback HTTP/2 and real worker processes.

- **Store conformance** (`internal/store/storetest`, 17 cases, run against **both** memory and PostgreSQL):
  - 50-goroutine idempotency storm (exactly 1 job)
  - key conflicts
  - monotonic fencing ("once fenced, always fenced" under 16 concurrent leaders)
  - stale-token rejection for every mutation
  - late-ack rejection after lease takeover, and expired-but-unreaped acks
  - ack replay idempotency
  - capacity, backpressure, cancel, retry/DLQ, release and delay semantics
  - renew-vs-reap race (never both win)
  - concurrent mixed-operation storm (deadlock and invariant check)
- **FSM legality matrix**: all 49 `(from, to)` pairs.
- **PostgreSQL-only**: schema guards (FSM trigger, fencing-regression trigger, lease CHECK, one-success index) and the frozen-zombie lock-holder regression.
- **Dispatcher**:
  - split-brain zombie leader, run for six zombie operations: dispatch, reap/requeue, ack, renew, submit, cancel. Each is rejected with `ErrStaleFencingToken`, the zombie steps down, and the store snapshot is unchanged byte-for-byte.
  - leader hard-kill mid-dispatch: 300 jobs, 2 schedulers, 3 workers.
  - worker crash with lease-expiry reclaim.
  - late-completing zombie worker.
  - backpressure and capacity, jitter bounds, DLQ exhaustion.
- **Worker**: heartbeats extending leases beyond the TTL, graceful drain, drain-timeout lease release, lease-loss abort, panic recovery.
- **Election**: memory (single leader, monotonic tokens, crash waits for TTL, partition → zombie learns on heal, cancellation) and real etcd (resign hand-over, crash → session-expiry failover, monotonic revisions).
- **API**: h2c negotiation, error code ↔ sentinel round trip, leader-hint failover, no retry on definitive errors.

## Measured results

Environment: Apple M4, Go 1.26.4, PostgreSQL 16.15, etcd server 3.7.1 (client v3.7.4). All figures below are copied
from actual runs in this repository's history; nothing is estimated.

### Verification runs

| Command | Result |
|---|---|
| `go vet ./...` | clean |
| `go build ./...` | clean |
| `go test -race -count=1 -cover ./...` (no external services) | all packages `ok`; PG/etcd suites skip |
| same + `PULSE_POSTGRES_DSN` + `PULSE_ETCD_ENDPOINTS`, `-coverpkg=./internal/...,./pkg/...` | **75 passed, 0 failed, 0 skipped; 84.2 % statement coverage** |
| `go test -race -count=2 ./...` with PG + etcd | **150 passed, 0 failed, 0 skipped, 0 data races** |
| `python3 -m py_compile chaos/run_chaos.py` | clean |

### In-process chaos simulation (`internal/chaos`, `go test -race`)

Setup:

- 2 schedulers and 4 workers (concurrency 8), all over real loopback HTTP/2.
- 1,000 jobs: about 70 % fast, 15 % slow (50–150 ms), 10 % flaky (fail 1–2 attempts) and 5 % poison (always fail, `max_attempts=3`).
- Each client gets 5–10 % RPC drops; half are lost *responses* after the server already committed.
- 10 % latency spikes of 50–300 ms.
- A scripted-then-random fault injector: leader partitions (split-brain), leader hard-kills plus restart, worker hard-kills plus replacement.
- Election TTL 300 ms, lease TTL 1.5 s.

Submissions are paced at roughly 100 jobs/s so faults land under load. Throughput therefore reflects that offered
rate plus chaos stalls; it is not a peak benchmark.

| Run (seed) | Lost | Dup. commits | Stale-token rejections | Leader crashes / partitions / worker crashes | Failover recovery mean / max (ms) | Throughput (jobs/s) | Latency p50 / p95 / p99 (ms) | Drops / lost responses / spikes | Idempotent submit replays |
|---|---|---|---|---|---|---|---|---|---|
| 1796083724024781000 | **0** | **0** | 10 | 4 / 4 / 6 | 271.1 / 297.4 | 77.8 | 54.0 / 1547.0 / 1946.3 | 163 / 174 / 417 | 39 |
| 1796083747285583000 | **0** | **0** | 6 | 3 / 3 / 7 | 273.9 / 325.0 | 91.1 | 68.6 / 1554.9 / 2042.9 | 176 / 157 / 421 | 44 |
| 1796083780809506000 | **0** | **0** | 14 | 2 / 5 / 6 | 271.3 / 317.6 | 100.1 | 75.0 / 623.2 / 1732.5 | 153 / 134 / 416 | 27 |

Every non-poison job reached `SUCCEEDED` with exactly one successful attempt. Its committed result came from the
committing attempt, verified against an execution ledger. Every poison job reached `DEAD_LETTER`. The p95/p99 tails
are dominated by the 1.5 s lease TTL: jobs whose worker crashed, or whose poll response was dropped, wait for
expiry. Recovery time is measured from fault injection to the new leader having registered its fencing token.
Rerun any schedule with `PULSE_CHAOS_SEED=<seed>`.

### Multi-process chaos (`run_chaos.py --mode local`)

Real `bin/scheduler` ×2 on PostgreSQL 16 + etcd, `bin/worker` ×3, 1,000 jobs over HTTP/1.1 JSON. Faults: SIGKILL
on the leader and on workers, and SIGSTOP/SIGCONT freezes of the leader (a real cross-process zombie). Election TTL
is 2 s and lease TTL 4 s.

| Seed | Stored / accepted | Succeeded / DLQ (= poison) | Lost | Dup. commits (SQL) | Leader-kill failover | Frozen-leader failover | Zombie tokens rejected by DB | Throughput | p50 / p95 / p99 (ms) |
|---|---|---|---|---|---|---|---|---|---|
| 2026 | 1000 / 1000 | 951 / 49 | **0** | **0** | 2040 ms | 1644 ms, 5020 ms¹ | 85 ✔, 87 ✔ (both stepped down) | 191.1 jobs/s | 94.7 / 393.0 / 525.3 |
| 7 | 1000 / 1000 | 937 / 63 | **0** | **0** | 2008 ms | 1870 ms, 1551 ms | 45 ✔, 47 ✔; the thawed zombie 47 also *attempted* a write and Postgres rejected it (stale write rejections = 1) | 199.4 jobs/s | 58.0 / 351.4 / 2099.9 |

¹ The frozen leader was paused while idle inside a fenced transaction, holding `FOR SHARE` on `fencing_state`. The
Postgres log shows `terminating connection due to idle-in-transaction timeout` at 18:10:15.785; the new leader
fenced in 2 ms later. Without the audit fix below, this failover would have waited until the zombie was resumed.

The Docker mode adds `docker pause` zombies, etcd-only network partitions (`docker network disconnect`, giving a
live zombie that can still reach Postgres and the workers) and `tc netem delay 300ms 50ms loss 5%`. Docker was not
available on the build machine, so that mode is validated only through `py_compile`, YAML parsing and CI
(`workflow_dispatch` job). The local mode above exercises the same assertions against real processes.

## Adversarial self-audit

| # | Finding | Fix | Regression test |
|---|---|---|---|
| 1 | Goroutines parked in long-polls must not outlive a step-down. | Requests run under a context merged with the leadership term; every term goroutine is joined. | `TestAuditStepDownReleasesLongPollsWithoutLeaks`: 20 parked polls return `NOT_LEADER` immediately, verified with goleak. |
| 2 | **Unbounded response.** Worker-controlled capacity and `max_assignments` let one poll lease the entire backlog. | `MaxAssignmentsPerPoll` server cap (default 256). | `TestAuditPollResponseBoundedDespiteWorkerControlledLimits`: returned 400 leases before the fix, 50 after. |
| 3 | **Orphaned leases.** A poller disconnecting while its claim commits leaves leases unowned until TTL. | The dispatcher releases them immediately (`OUTCOME_RELEASED`). | `TestAuditOrphanedLeasesReleasedWhenPollerDisconnects`: failed before the fix. |
| 4 | Check-then-act: a request that passed the leadership check could write after a newer leader fenced. | This was already safe, because fencing is verified inside the write transaction; now pinned by a test. | `TestAuditInflightWriteFromDeposedLeaderIsFenced`: a write delayed past B's fence is rejected and the job is untouched. |
| 5 | Leadership flapping under load. | — | `TestAuditLeadershipFlappingUnderLoad`: 16 terms and 5,390 commits with strictly increasing tokens, no double commit, no leaks. |
| 6 | **Hot loop.** A term that cannot be fenced re-campaigned immediately and forever (seen with a restarted memory elector against persistent Postgres). | Back off `CampaignRetry` after a failed term; `MemoryCluster.SeedToken` from the store. | `TestAuditUnfenceableTermBacksOffAndSeedingRecovers`: 100 fence attempts in 500 ms before the fix; bounded after it (the test asserts ≤ 8). |
| 7 | **Frozen-zombie lock holder.** A paused leader idle inside a transaction blocks the new leader's `FOR UPDATE` on `fencing_state` indefinitely. | Store sessions default to `idle_in_transaction_session_timeout=5s` and `statement_timeout=30s`. | `TestPostgresFrozenZombieTransactionCannotBlockFailover`: the new leader fences after 1.00 s with the timeout set to 1 s. Also observed live (footnote ¹). |
| 8 | Lock inversion and deadlock risk across claim / renew / complete / reap / cancel. | Documented lock order; `CompleteAttempt` locks `jobs` before `job_attempts`. | `ConcurrentMixedOperationsKeepInvariants` passes on real PostgreSQL with no `40P01`. |
| 9 | Racy renewal vs. reaping at the expiry boundary. | Both are row-atomic and use the same `expires >= now` predicate. | `RenewVersusReapRaceHasSingleWinner`, 40 boundary rounds on memory and PostgreSQL. |
| 10 | Slow request bodies. | `ReadTimeout` 30 s and a 4 MiB body cap on the RPC server. | — (configuration hardening, no dedicated test) |

Each regression test for findings 2, 3 and 6 was verified to **fail** with its fix reverted.

**Known limitations:**

- The Postgres backlog bound is soft under concurrent submissions (READ COMMITTED count).
- The in-memory store keeps terminal jobs forever (dev mode).
- Executors must honour context cancellation for drains to complete.
- Docker images use alpine + `iproute2` (for `tc netem`) rather than distroless.
