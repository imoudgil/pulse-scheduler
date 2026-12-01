# pulse-scheduler — engineering guardrails

These rules are non-negotiable for every change in this repository (human or AI authored).

## Go & concurrency
- Go 1.22+ idioms only: `context.Context` is the first parameter of every blocking or I/O call and is
  propagated end-to-end; never store a context in a struct except for an explicitly owned lifecycle.
- Wrap every returned error with context: `fmt.Errorf("claim jobs for %s: %w", workerID, err)`.
  Compare with `errors.Is` / `errors.As`, never by string.
- Zero goroutine leaks: every goroutine has an owner, a stop signal (context or channel) and is joined
  (`sync.WaitGroup`) before its owner returns. Tests enforce this with `go.uber.org/goleak`.
- No unbounded growth: channels are bounded, per-key maps are pruned or replaced with fixed lock stripes,
  retry loops are capped by context deadlines.
- Lock ordering is documented where more than one lock (or row lock) is taken. Postgres transactions always
  lock `fencing_state` → `jobs` → `job_attempts`.

## Correctness invariants
- **Fencing:** every leader-to-store state mutation MUST carry the leader's monotonic `FencingToken`. The store
  verifies it atomically inside the same transaction as the mutation (`current_fencing_token <= $token`) and
  rejects older tokens with `model.ErrStaleFencingToken`. A dispatcher that observes that error steps down
  immediately.
- **Idempotency:** every job submission MUST carry an `idempotency_key`. Re-submitting the same key returns the
  original job; re-using a key with a different payload fails with `model.ErrDuplicateIdempotencyKey`.
- **State machine:** every job state change MUST be validated by `model.ValidateTransition`:
  `PENDING → LEASED → RUNNING → SUCCEEDED | FAILED_RETRYABLE → PENDING | DEAD_LETTER`, plus `CANCELLED`
  from every non-terminal state, and `LEASED → FAILED_RETRYABLE` for leases that expire before start.
  Multi-hop changes are applied hop-by-hop, each hop validated (Postgres enforces the same graph in a trigger).
- **Exactly-once commit:** acks are accepted only from the attempt that currently owns an unexpired lease;
  repeated acks for an already-committed attempt are idempotent no-ops (`duplicate=true`).

## Quality gates
- `go vet ./...` and `go test -race ./...` must pass for every package.
- Never mock out core concurrency, lease expiration, fencing-token rejection or failover logic in tests.
  Use the real in-memory store/elector (which enforce the same invariants as Postgres/etcd) with real clocks.
- `memory` and `postgres` stores share one conformance suite (`internal/store/storetest`); a behaviour change
  must land in both implementations.
