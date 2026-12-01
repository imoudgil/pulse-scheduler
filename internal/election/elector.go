// Package election provides leader election with monotonic fencing tokens.
//
// A successful Campaign is the "elected" event and carries the term's FencingToken; Term.Done() is the "lost"
// event (lease expiry, session loss, resignation). Tokens strictly increase across successive terms of the same
// election, so the store can reject writes from any deposed leader.
package election

import (
	"context"
	"errors"

	"github.com/imoudgil/pulse-scheduler/internal/model"
)

// Elector campaigns for leadership of a single election.
type Elector interface {
	// Campaign blocks until this node becomes leader or ctx is done.
	Campaign(ctx context.Context) (Term, error)
	// Leader returns the current leader as seen by the coordination service.
	Leader(ctx context.Context) (LeaderInfo, error)
	// Close stops background work and releases resources.
	Close() error
}

// Term is one leadership tenure.
type Term interface {
	// Token is the term's monotonic fencing token.
	Token() model.FencingToken
	// Done is closed when this node is known to have lost leadership.
	Done() <-chan struct{}
	// Resign gives up leadership (if still held) and closes Done.
	Resign(ctx context.Context) error
}

// LeaderInfo identifies a leader.
type LeaderInfo struct {
	NodeID string
	Addr   string
	Token  model.FencingToken
}

var (
	// ErrNoLeader means no node currently holds a valid lease.
	ErrNoLeader = errors.New("no leader elected")
	// ErrPartitioned means this node cannot reach the coordination service.
	ErrPartitioned = errors.New("partitioned from coordination service")
	// ErrClosed means the elector was closed or killed.
	ErrClosed = errors.New("elector closed")
)
