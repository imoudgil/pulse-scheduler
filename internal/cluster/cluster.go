// Package cluster runs a complete pulse-scheduler deployment inside one process: N scheduler replicas (each a
// real Dispatcher behind a real loopback HTTP/2 server, campaigning on a shared in-memory election) and M worker
// processes (each a real Worker talking to the schedulers through the failover-aware api.Client). The shared
// store.Memory plays the role of PostgreSQL. Tests use it to crash, restart and partition nodes deterministically.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/dispatcher"
	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/store"
	"github.com/imoudgil/pulse-scheduler/internal/telemetry"
	"github.com/imoudgil/pulse-scheduler/internal/worker"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

// Config describes the simulated deployment.
type Config struct {
	Schedulers        int
	Workers           int
	WorkerConcurrency int
	ElectionTTL       time.Duration
	Dispatcher        dispatcher.Config // NodeID, AdvertiseAddr, Metrics, OnLeadershipChange are set per node
	WorkerPollWait    time.Duration
	WorkerDrain       time.Duration
	// WrapTransport wraps the HTTP transport of every client (fault injection). name is the client name.
	WrapTransport func(name string, base http.RoundTripper) http.RoundTripper
	// NewExecutor returns the executor for a worker.
	NewExecutor func(workerID string) worker.Executor
	// OnLeadershipChange observes every node's leadership transitions.
	OnLeadershipChange func(dispatcher.LeadershipEvent)
	Logger             *slog.Logger
}

// Cluster is a running in-process deployment.
type Cluster struct {
	cfg      Config
	Store    *store.Memory
	Election *election.MemoryCluster

	mu      sync.Mutex
	nodes   []*Node
	workers map[string]*WorkerProc
	clients []*api.Client
	gen     int
}

// Node is a scheduler replica.
type Node struct {
	ID       string
	Addr     string // http://127.0.0.1:port
	hostPort string
	Metrics  *telemetry.Metrics

	mu         sync.Mutex
	dispatcher *dispatcher.Dispatcher
	elector    *election.MemoryElector
	srv        *http.Server
	cancel     context.CancelFunc
	done       chan struct{}
}

// WorkerProc is a worker process.
type WorkerProc struct {
	ID     string
	Worker *worker.Worker
	client *api.Client
	cancel context.CancelFunc
	done   chan struct{}
}

// New starts the cluster.
func New(cfg Config) (*Cluster, error) {
	if cfg.Schedulers <= 0 {
		cfg.Schedulers = 2
	}
	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = 4
	}
	if cfg.ElectionTTL <= 0 {
		cfg.ElectionTTL = 300 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = telemetry.DiscardLogger()
	}
	if cfg.NewExecutor == nil {
		cfg.NewExecutor = func(string) worker.Executor { return worker.SimExecutor{} }
	}
	c := &Cluster{cfg: cfg, Store: store.NewMemory(), Election: election.NewMemoryCluster(), workers: map[string]*WorkerProc{}}
	for i := 0; i < cfg.Schedulers; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("listen: %w", err)
		}
		n := &Node{ID: fmt.Sprintf("scheduler-%d", i+1), hostPort: ln.Addr().String(), Metrics: telemetry.NewMetrics()}
		n.Addr = "http://" + n.hostPort
		c.nodes = append(c.nodes, n)
		c.startNode(n, ln)
	}
	for i := 0; i < cfg.Workers; i++ {
		if _, err := c.StartWorker(fmt.Sprintf("worker-%d", i+1)); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// Endpoints returns every scheduler URL.
func (c *Cluster) Endpoints() []string {
	out := make([]string, len(c.nodes))
	for i, n := range c.nodes {
		out[i] = n.Addr
	}
	return out
}

// Nodes returns the scheduler replicas.
func (c *Cluster) Nodes() []*Node { return c.nodes }

// NewClient returns a failover-aware client for all schedulers. It is closed by Close.
func (c *Cluster) NewClient(name string) *api.Client {
	var rt http.RoundTripper = api.NewTransport()
	if c.cfg.WrapTransport != nil {
		rt = c.cfg.WrapTransport(name, rt)
	}
	cl, err := api.NewClient(api.ClientConfig{Endpoints: c.Endpoints(), Transport: rt, RequestTimeout: 3 * time.Second, MaxAttempts: 12})
	if err != nil {
		panic(err) // endpoints are always non-empty here
	}
	c.mu.Lock()
	c.clients = append(c.clients, cl)
	c.mu.Unlock()
	return cl
}

func (c *Cluster) startNode(n *Node, ln net.Listener) {
	dcfg := c.cfg.Dispatcher
	dcfg.NodeID, dcfg.AdvertiseAddr, dcfg.Metrics = n.ID, n.Addr, n.Metrics
	dcfg.Logger = c.cfg.Logger
	dcfg.OnLeadershipChange = c.cfg.OnLeadershipChange
	el := c.Election.NewElector(n.ID, n.Addr, c.cfg.ElectionTTL)
	d := dispatcher.New(dcfg, c.Store, el)
	mux := http.NewServeMux()
	api.Register(mux, d)
	srv := api.NewServer(n.hostPort, mux)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = d.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.cfg.Logger.Error("serve", "node", n.ID, "err", err)
		}
	}()
	go func() {
		wg.Wait()
		close(done)
	}()
	n.mu.Lock()
	n.dispatcher, n.elector, n.srv, n.cancel, n.done = d, el, srv, cancel, done
	n.mu.Unlock()
}

// Dispatcher returns the node's current dispatcher (nil while crashed).
func (n *Node) Dispatcher() *dispatcher.Dispatcher {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.dispatcher
}

// IsLeader reports whether the node is alive and leading.
func (n *Node) IsLeader() bool {
	d := n.Dispatcher()
	return d != nil && d.IsLeader()
}

// Leader returns the leading node, if any.
func (c *Cluster) Leader() *Node {
	for _, n := range c.nodes {
		if n.IsLeader() {
			return n
		}
	}
	return nil
}

// WaitForLeader blocks until some node other than exclude leads.
func (c *Cluster) WaitForLeader(ctx context.Context, exclude *Node) (*Node, error) {
	t := time.NewTicker(2 * time.Millisecond)
	defer t.Stop()
	for {
		for _, n := range c.nodes {
			if n != exclude && n.IsLeader() {
				return n, nil
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for leader: %w", ctx.Err())
		case <-t.C:
		}
	}
}

// KillNode hard-crashes a scheduler: its HTTP server drops every connection, it stops renewing its election
// lease without resigning (the lease must expire) and its dispatcher stops. Blocks until fully stopped.
func (c *Cluster) KillNode(n *Node) {
	n.mu.Lock()
	el, srv, cancel, done := n.elector, n.srv, n.cancel, n.done
	n.dispatcher = nil
	n.mu.Unlock()
	if srv == nil {
		return
	}
	el.Kill()
	_ = srv.Close()
	cancel()
	<-done
	n.mu.Lock()
	n.srv = nil
	n.mu.Unlock()
}

// RestartNode starts a crashed scheduler again on the same address.
func (c *Cluster) RestartNode(n *Node) error {
	n.mu.Lock()
	running := n.srv != nil
	n.mu.Unlock()
	if running {
		return fmt.Errorf("node %s is running", n.ID)
	}
	var (
		ln  net.Listener
		err error
	)
	for i := 0; i < 100; i++ {
		if ln, err = net.Listen("tcp", n.hostPort); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		return fmt.Errorf("relisten %s: %w", n.hostPort, err)
	}
	c.startNode(n, ln)
	return nil
}

// StopNode gracefully stops a scheduler (resigns leadership, drains HTTP).
func (c *Cluster) StopNode(n *Node) {
	n.mu.Lock()
	el, srv, cancel, done := n.elector, n.srv, n.cancel, n.done
	n.dispatcher = nil
	n.mu.Unlock()
	if srv == nil {
		return
	}
	cancel()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	_ = srv.Shutdown(ctx)
	stop()
	<-done
	_ = el.Close()
	n.mu.Lock()
	n.srv = nil
	n.mu.Unlock()
}

// StartWorker starts a worker process with the given id.
func (c *Cluster) StartWorker(id string) (*WorkerProc, error) {
	cl := c.NewClient(id)
	w, err := worker.New(worker.Config{
		ID: id, Concurrency: c.cfg.WorkerConcurrency, Client: cl, Executor: c.cfg.NewExecutor(id),
		PollWait: c.cfg.WorkerPollWait, DrainTimeout: c.cfg.WorkerDrain, Logger: c.cfg.Logger,
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &WorkerProc{ID: id, Worker: w, client: cl, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		_ = w.Run(ctx)
	}()
	c.mu.Lock()
	c.workers[id] = p
	c.mu.Unlock()
	return p, nil
}

// Workers returns the running worker processes.
func (c *Cluster) Workers() []*WorkerProc {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*WorkerProc, 0, len(c.workers))
	for _, p := range c.workers {
		out = append(out, p)
	}
	return out
}

// KillWorker hard-crashes a worker (no acks, no lease release) and waits for it to stop.
func (c *Cluster) KillWorker(id string) bool {
	c.mu.Lock()
	p := c.workers[id]
	delete(c.workers, id)
	c.mu.Unlock()
	if p == nil {
		return false
	}
	p.Worker.Kill()
	<-p.done
	p.cancel()
	p.client.CloseIdleConnections()
	return true
}

// StopWorker gracefully drains a worker.
func (c *Cluster) StopWorker(id string) bool {
	c.mu.Lock()
	p := c.workers[id]
	delete(c.workers, id)
	c.mu.Unlock()
	if p == nil {
		return false
	}
	p.cancel()
	<-p.done
	p.client.CloseIdleConnections()
	return true
}

// NextWorkerID returns a fresh worker id (restarted processes get new identities, like new pods).
func (c *Cluster) NextWorkerID(prefix string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	return fmt.Sprintf("%s-gen%d", prefix, c.gen)
}

// Close stops every worker, releases client connections (so HTTP/2 GOAWAY does not have to wait for clients to
// hang up) and then stops every scheduler.
func (c *Cluster) Close() {
	for _, p := range c.Workers() {
		c.StopWorker(p.ID)
	}
	c.mu.Lock()
	clients := c.clients
	c.clients = nil
	c.mu.Unlock()
	for _, cl := range clients {
		cl.CloseIdleConnections()
	}
	for _, n := range c.nodes {
		c.StopNode(n)
	}
}
