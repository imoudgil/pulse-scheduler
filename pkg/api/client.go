package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// ClientConfig configures a Client.
type ClientConfig struct {
	// Endpoints are scheduler base URLs, e.g. "http://scheduler-1:8080". The client fails over between them.
	Endpoints []string
	// Transport overrides the HTTP transport (e.g. a fault-injecting wrapper). Defaults to NewTransport().
	Transport http.RoundTripper
	// RequestTimeout bounds one attempt (long-poll wait time is added on top). Default 5s.
	RequestTimeout time.Duration
	// MaxAttempts bounds attempts per call across failovers. Default 3 * len(Endpoints) + 2.
	MaxAttempts int
	// RetryBackoff is the base of the jittered retry backoff (capped at 1s). Default 25ms.
	RetryBackoff time.Duration
}

// Client is a failover-aware SchedulerService client. Failover-class errors (NOT_LEADER, STALE_FENCING_TOKEN,
// UNAVAILABLE, transport errors) are retried on the hinted leader or the next endpoint. Every RPC is safe to
// retry: submissions are deduplicated by idempotency key and acks by attempt id.
type Client struct {
	cfg       ClientConfig
	http      *http.Client
	preferred atomic.Int64
}

var _ SchedulerService = (*Client)(nil)

// NewTransport returns an HTTP/2 cleartext (h2c, prior knowledge) transport.
func NewTransport() *http.Transport {
	p := new(http.Protocols)
	p.SetUnencryptedHTTP2(true)
	return &http.Transport{
		Protocols:           p,
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}
}

// NewClient validates cfg and returns a client.
func NewClient(cfg ClientConfig) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("api client: at least one endpoint is required")
	}
	eps := make([]string, len(cfg.Endpoints))
	for i, e := range cfg.Endpoints {
		eps[i] = strings.TrimRight(e, "/")
	}
	cfg.Endpoints = eps
	if cfg.Transport == nil {
		cfg.Transport = NewTransport()
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3*len(eps) + 2
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 25 * time.Millisecond
	}
	return &Client{cfg: cfg, http: &http.Client{Transport: cfg.Transport}}, nil
}

// CloseIdleConnections releases pooled connections.
func (c *Client) CloseIdleConnections() { c.http.CloseIdleConnections() }

func (c *Client) indexOf(addr string) int {
	addr = strings.TrimRight(addr, "/")
	for i, e := range c.cfg.Endpoints {
		if e == addr {
			return i
		}
	}
	return -1
}

func (c *Client) call(ctx context.Context, method string, req, resp any, extra time.Duration) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("%s: encode request: %w", method, err)
	}
	n := int64(len(c.cfg.Endpoints))
	var lastErr error
	for attempt := 0; attempt < c.cfg.MaxAttempts; attempt++ {
		if attempt > 0 {
			ceil := min(c.cfg.RetryBackoff<<min(attempt-1, 10), time.Second)
			t := time.NewTimer(time.Duration(rand.Int64N(int64(ceil)) + 1))
			select {
			case <-ctx.Done():
				t.Stop()
				return fmt.Errorf("%s: %w (last error: %v)", method, ctx.Err(), lastErr)
			case <-t.C:
			}
		}
		idx := c.preferred.Load()
		err := c.do(ctx, c.cfg.Endpoints[idx%n], method, body, resp, extra)
		if err == nil {
			return nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return fmt.Errorf("%s: %w (last error: %v)", method, ctx.Err(), lastErr)
		}
		var ae *Error
		if errors.As(err, &ae) {
			if !ae.Retryable() {
				return err
			}
			if i := c.indexOf(ae.LeaderHint); i >= 0 && int64(i) != idx%n {
				c.preferred.CompareAndSwap(idx, int64(i))
				continue
			}
		}
		c.preferred.CompareAndSwap(idx, (idx+1)%n)
	}
	return fmt.Errorf("%s: gave up after %d attempts: %w", method, c.cfg.MaxAttempts, lastErr)
}

func (c *Client) do(ctx context.Context, endpoint, method string, body []byte, out any, extra time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout+extra)
	defer cancel()
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+ServicePrefix+method, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%s: build request: %w", method, err)
	}
	hreq.Header.Set("Content-Type", "application/json")
	hresp, err := c.http.Do(hreq)
	if err != nil {
		return &Error{Code: CodeUnavailable, Message: fmt.Sprintf("%s %s: %v", method, endpoint, err)}
	}
	defer hresp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(hresp.Body, MaxRequestBytes))
	if err != nil {
		return &Error{Code: CodeUnavailable, Message: fmt.Sprintf("%s %s: read response: %v", method, endpoint, err)}
	}
	if hresp.StatusCode != http.StatusOK {
		ae := &Error{}
		if jerr := json.Unmarshal(data, ae); jerr != nil || ae.Code == "" {
			ae = &Error{Code: CodeUnavailable, Message: fmt.Sprintf("%s %s: HTTP %d", method, endpoint, hresp.StatusCode)}
		}
		return ae
	}
	if err := json.Unmarshal(data, out); err != nil {
		return &Error{Code: CodeUnavailable, Message: fmt.Sprintf("%s %s: decode response: %v", method, endpoint, err)}
	}
	return nil
}

// SubmitJob implements SchedulerService.
func (c *Client) SubmitJob(ctx context.Context, req *SubmitJobRequest) (*SubmitJobResponse, error) {
	resp := new(SubmitJobResponse)
	return resp, c.call(ctx, MethodSubmitJob, req, resp, 0)
}

// GetJob implements SchedulerService.
func (c *Client) GetJob(ctx context.Context, req *GetJobRequest) (*GetJobResponse, error) {
	resp := new(GetJobResponse)
	return resp, c.call(ctx, MethodGetJob, req, resp, 0)
}

// CancelJob implements SchedulerService.
func (c *Client) CancelJob(ctx context.Context, req *CancelJobRequest) (*CancelJobResponse, error) {
	resp := new(CancelJobResponse)
	return resp, c.call(ctx, MethodCancelJob, req, resp, 0)
}

// RegisterWorker implements SchedulerService.
func (c *Client) RegisterWorker(ctx context.Context, req *RegisterWorkerRequest) (*RegisterWorkerResponse, error) {
	resp := new(RegisterWorkerResponse)
	return resp, c.call(ctx, MethodRegisterWorker, req, resp, 0)
}

// Heartbeat implements SchedulerService.
func (c *Client) Heartbeat(ctx context.Context, req *HeartbeatRequest) (*HeartbeatResponse, error) {
	resp := new(HeartbeatResponse)
	return resp, c.call(ctx, MethodHeartbeat, req, resp, 0)
}

// PollAssignments implements SchedulerService.
func (c *Client) PollAssignments(ctx context.Context, req *PollAssignmentsRequest) (*PollAssignmentsResponse, error) {
	resp := new(PollAssignmentsResponse)
	return resp, c.call(ctx, MethodPollAssignments, req, resp, time.Duration(req.WaitMs)*time.Millisecond)
}

// AckResult implements SchedulerService.
func (c *Client) AckResult(ctx context.Context, req *AckResultRequest) (*AckResultResponse, error) {
	resp := new(AckResultResponse)
	return resp, c.call(ctx, MethodAckResult, req, resp, 0)
}
