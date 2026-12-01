package election

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// MemoryCluster is an in-process coordination service with real lease TTLs. It plays the role of etcd for tests
// and single-binary deployments and exposes fault hooks (ForceExpire, Partition, Heal) for deterministic failover
// and split-brain tests.
type MemoryCluster struct {
	mu          sync.Mutex
	token       model.FencingToken
	leader      *memTerm
	expiresAt   time.Time
	partitioned map[string]bool
	changed     chan struct{}
}

// NewMemoryCluster returns an empty election.
func NewMemoryCluster() *MemoryCluster {
	return &MemoryCluster{partitioned: make(map[string]bool), changed: make(chan struct{})}
}

// SeedToken raises the token counter to at least t, so terms issued by a freshly started in-memory election are
// newer than every token a persistent store has already seen (single-replica mode on PostgreSQL).
func (c *MemoryCluster) SeedToken(t model.FencingToken) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.token = max(c.token, t)
}

func (c *MemoryCluster) broadcastLocked() {
	close(c.changed)
	c.changed = make(chan struct{})
}

// NewElector returns an elector for nodeID that advertises addr and holds leases for ttl.
func (c *MemoryCluster) NewElector(nodeID, addr string, ttl time.Duration) *MemoryElector {
	if ttl <= 0 {
		ttl = time.Second
	}
	return &MemoryElector{c: c, nodeID: nodeID, addr: addr, ttl: ttl, closed: make(chan struct{})}
}

// ForceExpire immediately expires nodeID's lease (as if its session timed out) and notifies the node.
func (c *MemoryCluster) ForceExpire(nodeID string) bool {
	c.mu.Lock()
	t := c.leader
	if t == nil || t.e.nodeID != nodeID {
		c.mu.Unlock()
		return false
	}
	c.leader = nil
	c.broadcastLocked()
	c.mu.Unlock()
	t.close()
	return true
}

// Partition cuts nodeID off from the coordination service: it can neither renew nor campaign, and it does NOT
// learn that its lease expired. A leader that is partitioned becomes a zombie that still believes it leads.
func (c *MemoryCluster) Partition(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.partitioned[nodeID] = true
}

// Heal reconnects nodeID. A zombie notices its lost leadership on its next keepalive.
func (c *MemoryCluster) Heal(nodeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.partitioned, nodeID)
	c.broadcastLocked()
}

// Leader returns the current lease holder, if its lease is still valid.
func (c *MemoryCluster) Leader() (LeaderInfo, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leaderLocked(time.Now())
}

func (c *MemoryCluster) leaderLocked(now time.Time) (LeaderInfo, bool) {
	if c.leader == nil || now.After(c.expiresAt) {
		return LeaderInfo{}, false
	}
	return LeaderInfo{NodeID: c.leader.e.nodeID, Addr: c.leader.e.addr, Token: c.leader.token}, true
}

// MemoryElector is one node's handle on a MemoryCluster.
type MemoryElector struct {
	c      *MemoryCluster
	nodeID string
	addr   string
	ttl    time.Duration

	killed    atomic.Bool
	closeOnce sync.Once
	closed    chan struct{}
	wg        sync.WaitGroup
}

var _ Elector = (*MemoryElector)(nil)

// Kill simulates a hard crash: the node stops renewing and resigning, so its lease must expire on its own.
func (e *MemoryElector) Kill() {
	e.killed.Store(true)
	_ = e.Close()
}

// Campaign implements Elector.
func (e *MemoryElector) Campaign(ctx context.Context) (Term, error) {
	poll := max(e.ttl/10, time.Millisecond)
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		select {
		case <-e.closed:
			return nil, ErrClosed
		default:
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t, changed := e.tryAcquire()
		if t != nil {
			e.wg.Add(1)
			go e.keepAlive(ctx, t)
			return t, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-e.closed:
			return nil, ErrClosed
		case <-changed:
		case <-ticker.C:
		}
	}
}

func (e *MemoryElector) tryAcquire() (*memTerm, <-chan struct{}) {
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.killed.Load() || c.partitioned[e.nodeID] {
		return nil, c.changed
	}
	now := time.Now()
	if c.leader != nil && !now.After(c.expiresAt) {
		return nil, c.changed
	}
	c.token++
	t := &memTerm{e: e, token: c.token, done: make(chan struct{})}
	c.leader, c.expiresAt = t, now.Add(e.ttl)
	c.broadcastLocked()
	return t, c.changed
}

// keepAlive renews the lease every ttl/3. It exits when the term ends, the campaign context ends (crash
// semantics: the lease is not released and expires on its own) or the elector is closed.
func (e *MemoryElector) keepAlive(ctx context.Context, t *memTerm) {
	defer e.wg.Done()
	ticker := time.NewTicker(max(e.ttl/3, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-t.done:
			return
		case <-ctx.Done():
			t.close()
			return
		case <-e.closed:
			t.close()
			return
		case <-ticker.C:
		}
		if !e.renew(t) {
			t.close()
			return
		}
	}
}

func (e *MemoryElector) renew(t *memTerm) bool {
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.killed.Load() {
		return false
	}
	if c.partitioned[e.nodeID] {
		return true // cannot reach the service and cannot learn about expiry: stays a zombie
	}
	now := time.Now()
	if c.leader != t || now.After(c.expiresAt) {
		if c.leader == t {
			c.leader = nil
			c.broadcastLocked()
		}
		return false
	}
	c.expiresAt = now.Add(e.ttl)
	return true
}

// Leader implements Elector.
func (e *MemoryElector) Leader(ctx context.Context) (LeaderInfo, error) {
	if err := ctx.Err(); err != nil {
		return LeaderInfo{}, err
	}
	c := e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.partitioned[e.nodeID] {
		return LeaderInfo{}, ErrPartitioned
	}
	li, ok := c.leaderLocked(time.Now())
	if !ok {
		return LeaderInfo{}, ErrNoLeader
	}
	return li, nil
}

// Close implements Elector. It stops keepalives without releasing leases.
func (e *MemoryElector) Close() error {
	e.closeOnce.Do(func() { close(e.closed) })
	e.wg.Wait()
	return nil
}

type memTerm struct {
	e     *MemoryElector
	token model.FencingToken
	once  sync.Once
	done  chan struct{}
}

func (t *memTerm) Token() model.FencingToken { return t.token }
func (t *memTerm) Done() <-chan struct{}     { return t.done }
func (t *memTerm) close()                    { t.once.Do(func() { close(t.done) }) }

// Resign implements Term.
func (t *memTerm) Resign(ctx context.Context) error {
	defer t.close()
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.e.killed.Load() {
		return ErrClosed
	}
	c := t.e.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.partitioned[t.e.nodeID] {
		return fmt.Errorf("resign term %d: %w", t.token, ErrPartitioned)
	}
	if c.leader == t {
		c.leader = nil
		c.broadcastLocked()
	}
	return nil
}
