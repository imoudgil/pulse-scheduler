// Package chaos provides network fault injection for the in-process chaos simulation.
package chaos

import (
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ErrInjectedDrop is returned for requests the fault injector dropped.
var ErrInjectedDrop = errors.New("chaos: injected RPC drop")

// FaultConfig describes the faults applied to each RPC.
type FaultConfig struct {
	// DropRate is the probability an RPC is lost. Half of the drops lose the request before it is sent, the other
	// half lose the response after the server processed it (the nastier case for exactly-once semantics).
	DropRate float64
	// SpikeRate is the probability an RPC is delayed by a latency spike in [SpikeMin, SpikeMax].
	SpikeRate          float64
	SpikeMin, SpikeMax time.Duration
}

// FaultTransport is an http.RoundTripper that injects latency spikes and drops.
type FaultTransport struct {
	base http.RoundTripper

	mu      sync.Mutex
	rng     *rand.Rand
	cfg     FaultConfig
	enabled bool

	Requests        atomic.Int64
	DroppedRequests atomic.Int64
	LostResponses   atomic.Int64
	Spikes          atomic.Int64
}

// NewFaultTransport wraps base with a deterministic, seeded fault injector (disabled until Enable).
func NewFaultTransport(base http.RoundTripper, seed uint64) *FaultTransport {
	return &FaultTransport{base: base, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

// Enable starts injecting faults with cfg.
func (f *FaultTransport) Enable(cfg FaultConfig) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cfg, f.enabled = cfg, true
}

// Disable stops injecting faults.
func (f *FaultTransport) Disable() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.enabled = false
}

type decision struct {
	spike                 time.Duration
	dropBefore, dropAfter bool
}

func (f *FaultTransport) decide() decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.enabled {
		return decision{}
	}
	var d decision
	if f.rng.Float64() < f.cfg.SpikeRate {
		span := int64(f.cfg.SpikeMax - f.cfg.SpikeMin)
		d.spike = f.cfg.SpikeMin
		if span > 0 {
			d.spike += time.Duration(f.rng.Int64N(span))
		}
	}
	if r := f.rng.Float64(); r < f.cfg.DropRate {
		d.dropBefore = r < f.cfg.DropRate/2
		d.dropAfter = !d.dropBefore
	}
	return d
}

// RoundTrip implements http.RoundTripper.
func (f *FaultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	f.Requests.Add(1)
	d := f.decide()
	if d.spike > 0 {
		f.Spikes.Add(1)
		t := time.NewTimer(d.spike)
		select {
		case <-req.Context().Done():
			t.Stop()
			closeBody(req)
			return nil, req.Context().Err()
		case <-t.C:
		}
	}
	if d.dropBefore {
		f.DroppedRequests.Add(1)
		closeBody(req)
		return nil, ErrInjectedDrop
	}
	resp, err := f.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if d.dropAfter {
		f.LostResponses.Add(1)
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		return nil, ErrInjectedDrop
	}
	return resp, nil
}

// CloseIdleConnections forwards to the wrapped transport.
func (f *FaultTransport) CloseIdleConnections() {
	if c, ok := f.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}
