package election_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/imoudgil/pulse-scheduler/internal/election"
)

// TestEtcdElectorFailover runs against a real etcd when PULSE_ETCD_ENDPOINTS is set: clean resignation hands over
// leadership immediately, a crashed leader (keepalives stopped, no resignation) is replaced once its session
// lease expires, and fencing tokens (leader-key create revisions) strictly increase.
func TestEtcdElectorFailover(t *testing.T) {
	eps := os.Getenv("PULSE_ETCD_ENDPOINTS")
	if eps == "" {
		t.Skip("PULSE_ETCD_ENDPOINTS not set; skipping etcd elector test")
	}
	prefix := fmt.Sprintf("/pulse-test/%d", time.Now().UnixNano())
	newEl := func(id string) *election.EtcdElector {
		e, err := election.NewEtcdElector(election.EtcdConfig{
			Endpoints: strings.Split(eps, ","), Prefix: prefix, NodeID: id, Addr: "http://" + id, TTL: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	a, b := newEl("a"), newEl("b")
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ta, err := a.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if li, err := b.Leader(ctx); err != nil || li.NodeID != "a" || li.Token != ta.Token() {
		t.Fatalf("leader = %+v, %v", li, err)
	}
	waiting := campaignAsync(ctx, b)
	select {
	case <-waiting:
		t.Fatal("b must not win while a leads")
	case <-time.After(300 * time.Millisecond):
	}
	if err := ta.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	tb, ok := <-waiting
	if !ok || tb.Token() <= ta.Token() {
		t.Fatalf("b must take over with a larger token (a=%d)", ta.Token())
	}

	// A third node cannot win while b leads.
	b2 := newEl("b2")
	defer b2.Close()
	shortCtx, shortCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = b2.Campaign(shortCtx)
	shortCancel()
	if err == nil {
		t.Fatal("b2 must not win while b leads")
	}
	if err := tb.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	// b2 wins, then "crashes": cancelling its campaign context stops session keepalives without resigning.
	crashCtx, crash := context.WithCancel(ctx)
	defer crash()
	tc, err := b2.Campaign(crashCtx)
	if err != nil {
		t.Fatal(err)
	}
	crash()
	start := time.Now()
	ta2, err := a.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < time.Second {
		t.Fatalf("crashed leader replaced after %v; its lease could not have expired yet", took)
	}
	select {
	case <-tc.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("crashed term must report Done")
	}
	if ta2.Token() <= tc.Token() {
		t.Fatalf("token not monotonic: %d <= %d", ta2.Token(), tc.Token())
	}
	_ = ta2.Resign(ctx)
}
