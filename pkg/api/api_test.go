package api_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/imoudgil/pulse-scheduler/internal/model"
	"github.com/imoudgil/pulse-scheduler/pkg/api"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// fakeService returns a configurable error from every method and records the negotiated protocol.
type fakeService struct {
	api.SchedulerService
	err   func() error
	proto atomic.Int32
	calls atomic.Int32
	hint  string
}

type hinted struct{ hint string }

func (h hinted) Error() string      { return "not leader" }
func (h hinted) Unwrap() error      { return model.ErrNotLeader }
func (h hinted) LeaderHint() string { return h.hint }

func (f *fakeService) GetJob(ctx context.Context, req *api.GetJobRequest) (*api.GetJobResponse, error) {
	f.calls.Add(1)
	if f.err != nil {
		if err := f.err(); err != nil {
			return nil, err
		}
	}
	return &api.GetJobResponse{Job: &api.Job{ID: req.JobID, Status: api.JobStatusSucceeded, Payload: []byte{0, 1, 2}}}, nil
}

func serve(t *testing.T, svc *fakeService) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.Register(mux, svc)
	srv := api.NewServer(ln.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svc.proto.Store(int32(r.ProtoMajor))
		mux.ServeHTTP(w, r)
	}))
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String()
}

func newClient(t *testing.T, eps ...string) *api.Client {
	t.Helper()
	c, err := api.NewClient(api.ClientConfig{Endpoints: eps, RequestTimeout: 2 * time.Second, RetryBackoff: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestClientSpeaksH2CAndRoundTripsBytes(t *testing.T) {
	svc := &fakeService{}
	c := newClient(t, serve(t, svc))
	resp, err := c.GetJob(context.Background(), &api.GetJobRequest{JobID: "j1"})
	if err != nil {
		t.Fatal(err)
	}
	if svc.proto.Load() != 2 {
		t.Fatalf("client must use HTTP/2 cleartext, server saw HTTP/%d", svc.proto.Load())
	}
	if resp.Job.ID != "j1" || string(resp.Job.Payload) != "\x00\x01\x02" {
		t.Fatalf("bad round trip: %+v", resp.Job)
	}
}

func TestErrorCodesRoundTripToSentinels(t *testing.T) {
	for _, sentinel := range []error{
		model.ErrQueueFull, model.ErrLeaseExpired, model.ErrInvalidTransition, model.ErrDuplicateIdempotencyKey,
		model.ErrNotFound, model.ErrUnknownWorker, model.ErrInvalidArgument,
	} {
		svc := &fakeService{err: func() error { return fmt.Errorf("wrapped: %w", sentinel) }}
		c := newClient(t, serve(t, svc))
		_, err := c.GetJob(context.Background(), &api.GetJobRequest{JobID: "x"})
		if !errors.Is(err, sentinel) {
			t.Fatalf("want %v across the wire, got %v", sentinel, err)
		}
		if svc.calls.Load() != 1 {
			t.Fatalf("definitive error %v must not be retried (%d calls)", sentinel, svc.calls.Load())
		}
	}
}

func TestClientFollowsLeaderHint(t *testing.T) {
	leader := &fakeService{}
	leaderURL := serve(t, leader)
	follower := &fakeService{err: func() error { return hinted{hint: leaderURL} }}
	followerURL := serve(t, follower)
	unreachable := "http://127.0.0.1:1" // nothing listens here
	c := newClient(t, followerURL, unreachable, leaderURL)
	for i := 0; i < 3; i++ {
		if _, err := c.GetJob(context.Background(), &api.GetJobRequest{JobID: "j"}); err != nil {
			t.Fatal(err)
		}
	}
	if follower.calls.Load() != 1 || leader.calls.Load() != 3 {
		t.Fatalf("client must jump to the hinted leader and stick to it: follower=%d leader=%d", follower.calls.Load(), leader.calls.Load())
	}
}

func TestClientFailsOverUnreachableEndpointsAndHonoursDeadline(t *testing.T) {
	ok := &fakeService{}
	c := newClient(t, "http://127.0.0.1:1", serve(t, ok))
	if _, err := c.GetJob(context.Background(), &api.GetJobRequest{JobID: "j"}); err != nil {
		t.Fatalf("must fail over past a dead endpoint: %v", err)
	}
	dead := newClient(t, "http://127.0.0.1:1")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := dead.GetJob(ctx, &api.GetJobRequest{JobID: "j"})
	if err == nil || time.Since(start) > time.Second {
		t.Fatalf("all endpoints down must fail within the caller deadline: err=%v after %v", err, time.Since(start))
	}
}
