// Package cli holds small helpers shared by the pulse binaries: env-backed flags and HTTP server lifecycle.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Env returns the environment variable or def.
func Env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// String registers a string flag defaulting to $env (or def).
func String(fs *flag.FlagSet, name, env, def, usage string) *string {
	return fs.String(name, Env(env, def), usage+" (env "+env+")")
}

// Int registers an int flag defaulting to $env (or def).
func Int(fs *flag.FlagSet, name, env string, def int, usage string) *int {
	if v, err := strconv.Atoi(Env(env, "")); err == nil {
		def = v
	}
	return fs.Int(name, def, usage+" (env "+env+")")
}

// Bool registers a bool flag defaulting to $env (or def).
func Bool(fs *flag.FlagSet, name, env string, def bool, usage string) *bool {
	if v, err := strconv.ParseBool(Env(env, "")); err == nil {
		def = v
	}
	return fs.Bool(name, def, usage+" (env "+env+")")
}

// Duration registers a duration flag defaulting to $env (or def).
func Duration(fs *flag.FlagSet, name, env string, def time.Duration, usage string) *time.Duration {
	if v, err := time.ParseDuration(Env(env, "")); err == nil {
		def = v
	}
	return fs.Duration(name, def, usage+" (env "+env+")")
}

// SplitList splits a comma-separated list, dropping empty items.
func SplitList(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Serve runs srv until ctx is cancelled, then shuts it down gracefully within timeout.
func Serve(ctx context.Context, srv *http.Server, timeout time.Duration, log *slog.Logger) error {
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()
	log.Info("http server listening", "addr", srv.Addr)
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	err := srv.Shutdown(sctx)
	if lerr := <-errCh; lerr != nil && !errors.Is(lerr, http.ErrServerClosed) && err == nil {
		err = lerr
	}
	return err
}

// JSON writes v with status.
func JSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
