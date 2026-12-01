package election_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/election"
	"github.com/imoudgil/pulse-scheduler/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const ttl = 150 * time.Millisecond

func campaignAsync(ctx context.Context, e election.Elector) <-chan election.Term {
	ch := make(chan election.Term, 1)
	go func() {
		t, err := e.Campaign(ctx)
		if err == nil {
			ch <- t
		}
		close(ch)
	}()
	return ch
}

func TestMemorySingleLeaderAndMonotonicTokens(t *testing.T) {
	c := election.NewMemoryCluster()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	els := []*election.MemoryElector{c.NewElector("a", "addr-a", ttl), c.NewElector("b", "addr-b", ttl), c.NewElector("c", "addr-c", ttl)}
	defer func() {
		for _, e := range els {
			_ = e.Close()
		}
	}()
	var last model.FencingToken
	for round := 0; round < 6; round++ {
		var (
			mu      sync.Mutex
			winners []election.Term
			wg      sync.WaitGroup
		)
		rctx, rcancel := context.WithTimeout(ctx, 3*ttl)
		for _, e := range els {
			wg.Add(1)
			go func(e *election.MemoryElector) {
				defer wg.Done()
				if term, err := e.Campaign(rctx); err == nil {
					mu.Lock()
					winners = append(winners, term)
					mu.Unlock()
				}
			}(e)
		}
		wg.Wait()
		rcancel()
		if len(winners) != 1 {
			t.Fatalf("round %d: want exactly one leader, got %d", round, len(winners))
		}
		tok := winners[0].Token()
		if tok <= last {
			t.Fatalf("round %d: token %d not greater than previous %d", round, tok, last)
		}
		last = tok
		if err := winners[0].Resign(ctx); err != nil {
			t.Fatalf("resign: %v", err)
		}
		<-winners[0].Done()
	}
}

func TestMemoryCrashFailoverWaitsForLeaseExpiry(t *testing.T) {
	c := election.NewMemoryCluster()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, b := c.NewElector("a", "addr-a", ttl), c.NewElector("b", "addr-b", ttl)
	defer b.Close()
	ta, err := a.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if li, err := b.Leader(ctx); err != nil || li.NodeID != "a" || li.Addr != "addr-a" {
		t.Fatalf("leader = %+v, %v", li, err)
	}
	killed := time.Now()
	a.Kill() // no resignation: b must wait for the lease to expire
	tb, err := b.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(killed); waited < ttl/2 {
		t.Fatalf("standby took over after %v, before the crashed leader's lease (%v) could expire", waited, ttl)
	}
	if tb.Token() <= ta.Token() {
		t.Fatalf("token not monotonic: %d <= %d", tb.Token(), ta.Token())
	}
	_ = tb.Resign(ctx)
}

func TestMemoryPartitionCreatesZombieThatLearnsOnHeal(t *testing.T) {
	c := election.NewMemoryCluster()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, b := c.NewElector("a", "addr-a", ttl), c.NewElector("b", "addr-b", ttl)
	defer a.Close()
	defer b.Close()
	ta, err := a.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c.Partition("a")
	if _, err := a.Leader(ctx); !errors.Is(err, election.ErrPartitioned) {
		t.Fatalf("partitioned node must not reach the service: %v", err)
	}
	tb, err := b.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if tb.Token() <= ta.Token() {
		t.Fatalf("new leader token %d must exceed zombie token %d", tb.Token(), ta.Token())
	}
	select {
	case <-ta.Done():
		t.Fatal("a partitioned leader must not learn it was deposed (that is what makes it a zombie)")
	case <-time.After(2 * ttl):
	}
	if err := ta.Resign(ctx); !errors.Is(err, election.ErrPartitioned) {
		t.Fatalf("partitioned resign must fail, got %v", err)
	}
	if li, _ := c.Leader(); li.NodeID != "b" {
		t.Fatalf("zombie resignation must not affect the real leader, leader=%+v", li)
	}
	c.Heal("a")
	if _, err := a.Campaign(ctxWithTimeout(t, 2*ttl)); err == nil {
		t.Fatal("healed node must not win while b holds a valid lease")
	}
	_ = tb.Resign(ctx)
}

func TestMemoryForceExpireNotifiesLeader(t *testing.T) {
	c := election.NewMemoryCluster()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, b := c.NewElector("a", "", ttl), c.NewElector("b", "", ttl)
	defer a.Close()
	defer b.Close()
	ta, err := a.Campaign(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waiting := campaignAsync(ctx, b)
	if !c.ForceExpire("a") {
		t.Fatal("ForceExpire must succeed for the leader")
	}
	select {
	case <-ta.Done():
	case <-time.After(time.Second):
		t.Fatal("ForceExpire must close the leader's term")
	}
	tb, ok := <-waiting
	if !ok || tb.Token() <= ta.Token() {
		t.Fatal("standby must take over with a larger token")
	}
	_ = tb.Resign(ctx)
}

func TestMemoryCampaignHonoursCancellation(t *testing.T) {
	c := election.NewMemoryCluster()
	a, b := c.NewElector("a", "", time.Hour), c.NewElector("b", "", time.Hour)
	defer a.Close()
	defer b.Close()
	if _, err := a.Campaign(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := b.Campaign(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
}

func ctxWithTimeout(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}
