package store_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/store/storetest"
)

// TestPostgresConformance runs the shared conformance suite against a real PostgreSQL when PULSE_POSTGRES_DSN is
// set (CI provides a postgres:16 service). Every subtest gets its own schema with freshly applied migrations.
func TestPostgresConformance(t *testing.T) {
	dsn := os.Getenv("PULSE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("PULSE_POSTGRES_DSN not set; skipping PostgreSQL conformance")
	}
	storetest.Run(t, func(t *testing.T) store.Store { return newPGStore(t, dsn) })
}

// TestPostgresSchemaGuards proves the database itself rejects FSM violations, fencing regressions and duplicate
// successful attempts, even for writes that bypass the Go store.
func TestPostgresSchemaGuards(t *testing.T) {
	dsn := os.Getenv("PULSE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("PULSE_POSTGRES_DSN not set")
	}
	s := newPGStore(t, dsn)
	ctx := context.Background()
	if _, err := s.AdvanceFencingToken(ctx, 3); err != nil {
		t.Fatal(err)
	}
	j, _, err := s.CreateJob(ctx, 3, model.JobSpec{IdempotencyKey: "g", Type: "t"}, store.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pool := s.(*pgStore).pool
	var idle string
	if err := pool.QueryRow(ctx, `SELECT current_setting('idle_in_transaction_session_timeout')`).Scan(&idle); err != nil || idle != "5s" {
		t.Fatalf("store sessions must default idle_in_transaction_session_timeout=5s (frozen-zombie guard), got %q %v", idle, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'SUCCEEDED', finished_at = now() WHERE id = $1::uuid`, j.ID); err == nil {
		t.Fatal("trigger must reject PENDING -> SUCCEEDED")
	}
	if _, err := pool.Exec(ctx, `UPDATE fencing_state SET current_fencing_token = 1`); err == nil {
		t.Fatal("trigger must reject fencing token regression")
	}
	var ok bool
	if err := pool.QueryRow(ctx, `SELECT pulse_fence(2)`).Scan(&ok); err != nil || ok {
		t.Fatalf("pulse_fence(2) with current 3 must be false, got %v %v", ok, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE jobs SET status = 'LEASED' WHERE id = $1::uuid`, j.ID); err == nil {
		t.Fatal("CHECK must reject a leased job without owner/expiry")
	}
	for i := 0; i < 2; i++ {
		_, err := pool.Exec(ctx, `INSERT INTO job_attempts (id, job_id, attempt_no, worker_id, fencing_token, status, lease_expires_at)
			VALUES ($1::uuid, $2::uuid, $3, 'w', 3, 'SUCCEEDED', now())`, model.NewID(), j.ID, i+1)
		if i == 1 && err == nil {
			t.Fatal("unique index must reject a second SUCCEEDED attempt")
		}
		if i == 0 && err != nil {
			t.Fatal(err)
		}
	}
}

// TestPostgresFrozenZombieTransactionCannotBlockFailover (audit regression): a leader frozen (GC pause, SIGSTOP,
// docker pause) while idle inside a fenced transaction holds FOR SHARE on fencing_state. The new leader's
// AdvanceFencingToken needs FOR UPDATE on that row; without idle_in_transaction_session_timeout it would block
// until the zombie woke up. The store sets that timeout, so failover completes and the zombie's session dies.
func TestPostgresFrozenZombieTransactionCannotBlockFailover(t *testing.T) {
	dsn := os.Getenv("PULSE_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("PULSE_POSTGRES_DSN not set")
	}
	s := newPGStoreWith(t, dsn, map[string]string{"idle_in_transaction_session_timeout": "1000"})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := s.AdvanceFencingToken(ctx, 1); err != nil {
		t.Fatal(err)
	}
	zombie, err := s.(*pgStore).pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = zombie.Rollback(context.Background()) }()
	var ok bool
	if err := zombie.QueryRow(ctx, `SELECT pulse_fence(1)`).Scan(&ok); err != nil || !ok {
		t.Fatalf("zombie fence: %v %v", ok, err)
	}
	// The zombie now "freezes" while holding the lock. The new leader registers its term.
	start := time.Now()
	prev, err := s.AdvanceFencingToken(ctx, 2)
	waited := time.Since(start)
	if err != nil || prev != 1 {
		t.Fatalf("new leader blocked or failed: prev=%d err=%v after %v", prev, err, waited)
	}
	if waited < 500*time.Millisecond || waited > 8*time.Second {
		t.Fatalf("fence took %v; expected to wait for the zombie session to be terminated (~1s)", waited)
	}
	if _, err := zombie.Exec(ctx, `SELECT 1`); err == nil {
		t.Fatal("the frozen zombie's session must have been terminated")
	}
	t.Logf("new leader fenced after %v while a frozen zombie held the fencing row", waited)
}

type pgStore struct {
	*store.Postgres
	pool *pgxpool.Pool
}

func newPGStore(t *testing.T, dsn string) store.Store { return newPGStoreWith(t, dsn, nil) }

func newPGStoreWith(t *testing.T, dsn string, params map[string]string) store.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	schema := fmt.Sprintf("pulse_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatalf("create schema: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	for k, v := range params {
		cfg.ConnConfig.RuntimeParams[k] = v
	}
	cfg.MaxConns = 32
	pg, err := store.NewPostgresFromConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	// Migrations must be idempotent.
	if err := pg.Migrate(ctx); err != nil {
		t.Fatalf("re-migrate: %v", err)
	}
	raw, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pg.Close()
		raw.Close()
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	return &pgStore{Postgres: pg, pool: raw}
}
