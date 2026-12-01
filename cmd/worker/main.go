// Command worker runs a pulse-scheduler worker process.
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
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/internal/worker"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

var version = "dev"

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "worker:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	host, _ := os.Hostname()
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	var (
		id          = cli.String(fs, "worker-id", "PULSE_WORKER_ID", fmt.Sprintf("%s-%d", host, os.Getpid()), "unique worker id")
		endpoints   = cli.String(fs, "scheduler-endpoints", "PULSE_SCHEDULER_ENDPOINTS", "http://127.0.0.1:8080", "comma-separated scheduler base URLs")
		concurrency = cli.Int(fs, "concurrency", "PULSE_CONCURRENCY", 8, "max concurrently executing attempts")
		pollWait    = cli.Duration(fs, "poll-wait", "PULSE_POLL_WAIT", 2*time.Second, "long-poll duration")
		drain       = cli.Duration(fs, "drain-timeout", "PULSE_DRAIN_TIMEOUT", 30*time.Second, "graceful drain budget before releasing leases")
		listen      = cli.String(fs, "listen", "PULSE_LISTEN", ":9090", "health/metrics listen address")
		executor    = cli.String(fs, "executor", "PULSE_EXECUTOR", "sim", "task executor: sim")
		logLevel    = cli.String(fs, "log-level", "PULSE_LOG_LEVEL", "info", "debug|info|warn|error")
	)
	if err := fs.Parse(args); err != nil {
		return err
	}
	log := telemetry.NewLogger(os.Stdout, *logLevel, "service", "pulse-worker", "worker_id", *id, "version", version)
	if *executor != "sim" {
		return fmt.Errorf("unknown --executor %q", *executor)
	}
	client, err := api.NewClient(api.ClientConfig{Endpoints: cli.SplitList(*endpoints)})
	if err != nil {
		return err
	}
	defer client.CloseIdleConnections()
	metrics := telemetry.NewMetrics()
	metrics.RegisterRuntimeCollectors()
	w, err := worker.New(worker.Config{
		ID: *id, Addr: *listen, Concurrency: *concurrency, Client: client, Executor: worker.SimExecutor{},
		PollWait: *pollWait, DrainTimeout: *drain, Logger: log, Metrics: metrics,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(rw http.ResponseWriter, _ *http.Request) {
		cli.JSON(rw, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(rw http.ResponseWriter, _ *http.Request) {
		cli.JSON(rw, http.StatusOK, map[string]any{"worker_id": *id, "active_attempts": len(w.ActiveAttempts())})
	})
	mux.Handle("GET /metrics", metrics.Handler())
	srv := api.NewServer(*listen, mux)

	// The health server outlives the drain so orchestrators can observe it; it stops after Run returns.
	httpCtx, stopHTTP := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := cli.Serve(httpCtx, srv, 5*time.Second, log); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("health server failed", "err", err)
		}
	}()
	log.Info("worker started", "endpoints", *endpoints, "concurrency", *concurrency)
	runErr := w.Run(ctx)
	log.Info("worker drained")
	stopHTTP()
	wg.Wait()
	return runErr
}
