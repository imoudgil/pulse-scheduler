package election

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// EtcdConfig configures an etcd-backed elector.
type EtcdConfig struct {
	Endpoints   []string
	DialTimeout time.Duration
	// Prefix is the election key prefix, e.g. "/pulse/leader".
	Prefix string
	NodeID string
	Addr   string
	// TTL is the session lease TTL; etcd rounds it to whole seconds (minimum 1s).
	TTL time.Duration
}

// EtcdElector implements Elector with go.etcd.io/etcd/client/v3/concurrency. The fencing token is the create
// revision of the leader key, which etcd guarantees to be globally monotonic, so a newer leader always holds a
// strictly larger token than every previous one.
type EtcdElector struct {
	client *clientv3.Client
	cfg    EtcdConfig

	mu     sync.Mutex
	terms  map[*etcdTerm]struct{}
	closed bool
}

var _ Elector = (*EtcdElector)(nil)

type leaderValue struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
}

// NewEtcdElector dials etcd. The returned elector owns the client.
func NewEtcdElector(cfg EtcdConfig) (*EtcdElector, error) {
	if len(cfg.Endpoints) == 0 || cfg.NodeID == "" {
		return nil, fmt.Errorf("%w: etcd endpoints and node id are required", model.ErrInvalidArgument)
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "/pulse/leader"
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	cli, err := clientv3.New(clientv3.Config{Endpoints: cfg.Endpoints, DialTimeout: cfg.DialTimeout, Logger: zap.NewNop()})
	if err != nil {
		return nil, fmt.Errorf("dial etcd %v: %w", cfg.Endpoints, err)
	}
	return &EtcdElector{client: cli, cfg: cfg, terms: make(map[*etcdTerm]struct{})}, nil
}

func (e *EtcdElector) ttlSeconds() int {
	s := int(e.cfg.TTL.Round(time.Second) / time.Second)
	return max(s, 1)
}

// Campaign implements Elector. A fresh session (lease) is created per term so an expired session can never be
// reused by a later term.
func (e *EtcdElector) Campaign(ctx context.Context) (Term, error) {
	e.mu.Lock()
	closed := e.closed
	e.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	// The session keepalive is bound to ctx: if the node dies (ctx cancelled) without resigning, keepalives stop
	// and the lease expires after TTL, exactly like a crashed process.
	session, err := concurrency.NewSession(e.client, concurrency.WithTTL(e.ttlSeconds()), concurrency.WithContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("create etcd session: %w", err)
	}
	el := concurrency.NewElection(session, e.cfg.Prefix)
	val, err := json.Marshal(leaderValue{NodeID: e.cfg.NodeID, Addr: e.cfg.Addr})
	if err != nil {
		_ = session.Close()
		return nil, fmt.Errorf("encode leader value: %w", err)
	}
	if err := el.Campaign(ctx, string(val)); err != nil {
		closeSession(session)
		return nil, fmt.Errorf("campaign: %w", err)
	}
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t := &etcdTerm{
		e: e, session: session, election: el, token: model.FencingToken(el.Rev()),
		done: make(chan struct{}), cancel: cancel, stopped: make(chan struct{}),
	}
	e.mu.Lock()
	e.terms[t] = struct{}{}
	e.mu.Unlock()
	go t.watch(wctx, ctx)
	return t, nil
}

func closeSession(s *concurrency.Session) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = revokeSession(ctx, s)
}

// revokeSession stops keepalives and revokes the lease with the caller's context. Session.Close is not used
// because it revokes with the session's own context, which is already cancelled after a crash/failed campaign.
func revokeSession(ctx context.Context, s *concurrency.Session) error {
	s.Orphan()
	if _, err := s.Client().Revoke(ctx, s.Lease()); err != nil && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return err
	}
	return nil
}

// Leader implements Elector.
func (e *EtcdElector) Leader(ctx context.Context) (LeaderInfo, error) {
	resp, err := e.client.Get(ctx, e.cfg.Prefix+"/", clientv3.WithFirstCreate()...)
	if err != nil {
		return LeaderInfo{}, fmt.Errorf("get leader: %w", err)
	}
	if len(resp.Kvs) == 0 {
		return LeaderInfo{}, ErrNoLeader
	}
	kv := resp.Kvs[0]
	var v leaderValue
	if err := json.Unmarshal(kv.Value, &v); err != nil {
		return LeaderInfo{}, fmt.Errorf("decode leader value: %w", err)
	}
	return LeaderInfo{NodeID: v.NodeID, Addr: v.Addr, Token: model.FencingToken(kv.CreateRevision)}, nil
}

// Close implements Elector: it resigns every live term and closes the client.
func (e *EtcdElector) Close() error {
	e.mu.Lock()
	e.closed = true
	terms := make([]*etcdTerm, 0, len(e.terms))
	for t := range e.terms {
		terms = append(terms, t)
	}
	e.mu.Unlock()
	for _, t := range terms {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = t.Resign(ctx)
		cancel()
	}
	return e.client.Close()
}

type etcdTerm struct {
	e        *EtcdElector
	session  *concurrency.Session
	election *concurrency.Election
	token    model.FencingToken

	once    sync.Once
	done    chan struct{}
	cancel  context.CancelFunc
	stopped chan struct{}
}

func (t *etcdTerm) Token() model.FencingToken { return t.token }
func (t *etcdTerm) Done() <-chan struct{}     { return t.done }

func (t *etcdTerm) lose() { t.once.Do(func() { close(t.done) }) }

// watch closes Done when the session expires, the leader key is deleted or the campaign context ends.
func (t *etcdTerm) watch(wctx, campaignCtx context.Context) {
	defer close(t.stopped)
	defer t.lose()
	wch := t.e.client.Watch(clientv3.WithRequireLeader(wctx), t.election.Key(), clientv3.WithRev(int64(t.token)+1))
	for {
		select {
		case <-wctx.Done():
			return
		case <-campaignCtx.Done():
			return
		case <-t.session.Done():
			return
		case resp, ok := <-wch:
			if !ok || resp.Err() != nil {
				return
			}
			for _, ev := range resp.Events {
				if ev.Type == clientv3.EventTypeDelete {
					return
				}
			}
		}
	}
}

// Resign implements Term.
func (t *etcdTerm) Resign(ctx context.Context) error {
	defer func() {
		t.cancel()
		<-t.stopped
		t.e.mu.Lock()
		delete(t.e.terms, t)
		t.e.mu.Unlock()
	}()
	var errs []error
	if err := t.election.Resign(ctx); err != nil {
		errs = append(errs, fmt.Errorf("resign: %w", err))
	}
	if err := revokeSession(ctx, t.session); err != nil {
		errs = append(errs, fmt.Errorf("revoke session lease: %w", err))
	}
	t.lose()
	return errors.Join(errs...)
}
