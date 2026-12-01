// Command scheduler runs one pulse-scheduler control-plane replica (active/standby via leader election).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/cli"
	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "scheduler:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	host, _ := os.Hostname()
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	var (
		nodeID      = cli.String(fs, "node-id", "PULSE_NODE_ID", host, "unique replica id")
		listen      = cli.String(fs, "listen", "PULSE_LISTEN", ":8080", "HTTP/2 (h2c) + HTTP/1.1 listen address for RPC, health and metrics")
		advertise   = cli.String(fs, "advertise-addr", "PULSE_ADVERTISE_ADDR", "", "base URL clients should use to reach this replica (leader hint)")
		storeKind   = cli.String(fs, "store", "PULSE_STORE", "memory", "job store: memory|postgres")
		dsn         = cli.String(fs, "postgres-dsn", "PULSE_POSTGRES_DSN", "", "PostgreSQL DSN (store=postgres)")
		migrate     = cli.Bool(fs, "migrate", "PULSE_MIGRATE", true, "apply embedded migrations on start (store=postgres)")
		electorKind = cli.String(fs, "elector", "PULSE_ELECTOR", "memory", "leader election: memory|etcd")
		etcdEPs     = cli.String(fs, "etcd-endpoints", "PULSE_ETCD_ENDPOINTS", "http://127.0.0.1:2379", "comma-separated etcd endpoints (elector=etcd)")
		prefix      = cli.String(fs, "election-prefix", "PULSE_ELECTION_PREFIX", "/pulse/leader", "etcd election key prefix")
		electionTTL = cli.Duration(fs, "election-ttl", "PULSE_ELECTION_TTL", 5*time.Second, "leadership lease TTL")
		leaseTTL    = cli.Duration(fs, "lease-ttl", "PULSE_LEASE_TTL", 15*time.Second, "worker job lease TTL")
		sweep       = cli.Duration(fs, "sweep-interval", "PULSE_SWEEP_INTERVAL", 250*time.Millisecond, "lease reaper / retry sweeper interval")
		retryBase   = cli.Duration(fs, "retry-base", "PULSE_RETRY_BASE", 500*time.Millisecond, "retry backoff base (full jitter)")
		retryMax    = cli.Duration(fs, "retry-max", "PULSE_RETRY_MAX", time.Minute, "retry backoff cap")
		maxBacklog  = cli.Int(fs, "max-backlog", "PULSE_MAX_BACKLOG", 100_000, "max non-terminal jobs before QUEUE_FULL (-1 disables)")
		maxAttempts = cli.Int(fs, "default-max-attempts", "PULSE_DEFAULT_MAX_ATTEMPTS", 5, "max attempts for jobs that do not set one")
		logLevel    = cli.String(fs, "log-level", "PULSE_LOG_LEVEL", "info", "debug|info|warn|error")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *advertise == "" {
		*advertise = "http://" + host + *listen
	}
	log := telemetry.NewLogger(os.Stdout, *logLevel, "service", "pulse-scheduler", "node_id", *nodeID, "version", version)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := openStore(ctx, *storeKind, *dsn, *migrate)
	if err != nil {
		return err
	}
	defer st.Close()

	var el election.Elector
	switch *electorKind {
	case "memory":
		log.Warn("memory elector: leadership is process-local, run a single replica (use --elector=etcd for HA)")
		cur, err := st.CurrentFencingToken(ctx)
		if err != nil {
			return fmt.Errorf("read fencing token: %w", err)
		}
		mc := election.NewMemoryCluster()
		mc.SeedToken(cur) // a restarted single replica must issue tokens newer than the persisted ones
		el = mc.NewElector(*nodeID, *advertise, *electionTTL)
	case "etcd":
		el, err = election.NewEtcdElector(election.EtcdConfig{
			Endpoints: cli.SplitList(*etcdEPs), Prefix: *prefix, NodeID: *nodeID, Addr: *advertise, TTL: *electionTTL,
		})
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown --elector %q", *electorKind)
	}
	defer el.Close()

	metrics := telemetry.NewMetrics()
	metrics.RegisterRuntimeCollectors()
	d := dispatcher.New(dispatcher.Config{
		NodeID: *nodeID, AdvertiseAddr: *advertise, LeaseTTL: *leaseTTL, SweepInterval: *sweep,
		RetryBaseBackoff: *retryBase, RetryMaxBackoff: *retryMax, MaxBacklog: *maxBacklog,
		DefaultMaxAttempts: *maxAttempts, Logger: log, Metrics: metrics,
	}, st, el)

	mux := http.NewServeMux()
	api.Register(mux, d)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		cli.JSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := st.Ping(pctx); err != nil {
			cli.JSON(w, http.StatusServiceUnavailable, map[string]string{"status": "store unavailable", "error": err.Error()})
			return
		}
		cli.JSON(w, http.StatusOK, d.Status())
	})
	mux.HandleFunc("GET /statusz", func(w http.ResponseWriter, _ *http.Request) { cli.JSON(w, http.StatusOK, d.Status()) })
	mux.Handle("GET /metrics", metrics.Handler())
	srv := api.NewServer(*listen, mux)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs <- d.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		if err := cli.Serve(ctx, srv, 10*time.Second, log); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- fmt.Errorf("http server: %w", err)
			stop()
		}
	}()
	log.Info("scheduler started", "store", *storeKind, "elector", *electorKind, "advertise", *advertise)
	wg.Wait()
	close(errs)
	var first error
	for err := range errs {
		if err != nil && first == nil {
			first = err
		}
	}
	log.Info("scheduler stopped")
	return first
}

func openStore(ctx context.Context, kind, dsn string, migrate bool) (store.Store, error) {
	switch kind {
	case "memory":
		return store.NewMemory(), nil
	case "postgres":
		if dsn == "" {
			return nil, errors.New("--postgres-dsn is required for --store=postgres")
		}
		var (
			pg  *store.Postgres
			err error
		)
		// The database may still be starting (docker compose): retry for up to a minute.
		for attempt := 0; attempt < 60; attempt++ {
			if pg, err = store.NewPostgres(ctx, dsn); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Second):
			}
		}
		if err != nil {
			return nil, err
		}
		if migrate {
			if err := pg.Migrate(ctx); err != nil {
				pg.Close()
				return nil, err
			}
		}
		return pg, nil
	default:
		return nil, fmt.Errorf("unknown --store %q", kind)
	}
}
