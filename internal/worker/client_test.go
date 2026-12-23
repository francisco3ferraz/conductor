package worker

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// fakeMaster answers worker calls as a leader, or as a follower that names
// leaderHint as the leader.
type fakeMaster struct {
	proto.UnimplementedMasterServiceServer
	leader       bool
	leaderHint   string
	rejectResult bool
	// hangResults makes ReportResult wait until the caller goes away, after
	// signalling on resultStarted.
	hangResults   bool
	resultStarted chan struct{}

	mu         sync.Mutex
	registered []string
	results    []string
	heartbeats int
	activeJobs int32 // from the last heartbeat
}

// Heartbeat refuses a worker this master does not list, as the real leader does.
func (m *fakeMaster) Heartbeat(_ context.Context, req *proto.HeartbeatRequest) (*proto.HeartbeatResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !slices.Contains(m.registered, req.WorkerId) {
		return nil, status.Error(codes.NotFound, "worker not registered")
	}
	m.heartbeats++
	m.activeJobs = req.Stats.GetActiveJobs()
	return &proto.HeartbeatResponse{Ack: true}, nil
}

func (m *fakeMaster) RegisterWorker(_ context.Context, req *proto.RegisterWorkerRequest) (*proto.RegisterWorkerResponse, error) {
	if !m.leader {
		return &proto.RegisterWorkerResponse{NotLeader: true, LeaderAddr: m.leaderHint}, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registered = append(m.registered, req.WorkerId)
	return &proto.RegisterWorkerResponse{Success: true}, nil
}

func (m *fakeMaster) ReportResult(ctx context.Context, req *proto.ReportResultRequest) (*proto.ReportResultResponse, error) {
	if m.hangResults {
		m.resultStarted <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if !m.leader {
		return &proto.ReportResultResponse{NotLeader: true, LeaderAddr: m.leaderHint}, nil
	}
	if m.rejectResult {
		return &proto.ReportResultResponse{Message: "job not found"}, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results = append(m.results, req.JobId)
	return &proto.ReportResultResponse{Success: true}, nil
}

func (m *fakeMaster) calls() (registered, results []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registered, m.results
}

func serve(t *testing.T, m proto.MasterServiceServer) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	proto.RegisterMasterServiceServer(s, m)
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return l.Addr().String()
}

// deadAddr returns an address nothing listens on.
func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func newTestClient(t *testing.T, masters ...string) *Client {
	t.Helper()
	c, err := NewClient("worker-1", masters, "localhost:9001", 4, zap.NewNop(), nil, func() (string, error) { return "unchecked", nil })
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// A worker runs for longer than any one token is valid.
func TestClientSendsANewTokenWithEachCall(t *testing.T) {
	var tokens []string
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		tokens = append(tokens, md.Get("authorization")...)
		return handler(ctx, req)
	}))
	proto.RegisterMasterServiceServer(s, &fakeMaster{leader: true})
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	issued := 0
	c, err := NewClient("worker-1", []string{l.Addr().String()}, "localhost:9001", 4, zap.NewNop(), nil, func() (string, error) {
		issued++
		return fmt.Sprintf("token-%d", issued), nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	require.NoError(t, c.Register(testCtx(t)))
	_, err = c.sendHeartbeat(testCtx(t), &proto.HeartbeatRequest{WorkerId: "worker-1"})
	require.NoError(t, err)

	assert.Equal(t, []string{"Bearer token-1", "Bearer token-2"}, tokens)
}

// localhost comes from /etc/hosts, so no call to it needs the DNS server.
func TestClientDoesNotWaitForDNS(t *testing.T) {
	original := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = original })
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	_, port, err := net.SplitHostPort(serve(t, &fakeMaster{leader: true}))
	require.NoError(t, err)
	c := newTestClient(t, net.JoinHostPort("localhost", port))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	assert.NoError(t, c.Register(ctx))
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// A worker is registered only with the master it currently talks to: after
// moving to another master the leader there has not accepted it yet.
func TestClientRegisteredFollowsCurrentMaster(t *testing.T) {
	first, second := serve(t, &fakeMaster{leader: true}), serve(t, &fakeMaster{leader: true})
	c := newTestClient(t, first, second)
	assert.False(t, c.Registered(), "before registering")

	require.NoError(t, c.Register(testCtx(t)))
	assert.True(t, c.Registered())

	require.NoError(t, c.switchMaster(first, ""))
	assert.False(t, c.Registered(), "moved to a master it has not registered with")

	require.NoError(t, c.Register(testCtx(t)))
	assert.True(t, c.Registered())
}

func TestClientSkipsUnreachableMaster(t *testing.T) {
	leader := &fakeMaster{leader: true}
	c := newTestClient(t, deadAddr(t), serve(t, leader))

	require.NoError(t, c.Register(testCtx(t)))
	require.NoError(t, c.ReportResult(testCtx(t), job.AttemptID{JobID: "job-1", Attempt: 1}, &job.Result{Success: true}))

	registered, results := leader.calls()
	assert.Equal(t, []string{"worker-1"}, registered)
	assert.Equal(t, []string{"job-1"}, results)
}

func TestClientFollowsLeaderHint(t *testing.T) {
	leader := &fakeMaster{leader: true}
	leaderAddr := serve(t, leader)
	// The hinted leader is not in the worker's list, so only the hint can lead there.
	follower := &fakeMaster{leaderHint: leaderAddr}
	c := newTestClient(t, serve(t, follower), deadAddr(t))

	require.NoError(t, c.ReportResult(testCtx(t), job.AttemptID{JobID: "job-1", Attempt: 1}, &job.Result{Success: true}))

	registered, results := leader.calls()
	assert.Equal(t, []string{"worker-1"}, registered, "the worker registers with a new leader before reporting")
	assert.Equal(t, []string{"job-1"}, results)
}

func TestClientRegistersAgainAfterLeaderChange(t *testing.T) {
	first := &fakeMaster{leader: true}
	second := &fakeMaster{leader: true}
	firstAddr := serve(t, first)
	c := newTestClient(t, firstAddr, serve(t, second))
	require.NoError(t, c.Register(testCtx(t)))

	first.leader = false // first steps down without knowing the new leader
	require.NoError(t, c.ReportResult(testCtx(t), job.AttemptID{JobID: "job-1", Attempt: 1}, &job.Result{Success: true}))

	registered, results := second.calls()
	assert.Equal(t, []string{"worker-1"}, registered)
	assert.Equal(t, []string{"job-1"}, results)
}

// While a result is in flight to one master, another call (in production the
// heartbeat) moves the client to the next master and closes the connection
// the result was using. The result must still be delivered.
func TestClientRetriesCallCutOffBySwitch(t *testing.T) {
	stuck := &fakeMaster{leader: true, hangResults: true, resultStarted: make(chan struct{}, 1)}
	next := &fakeMaster{leader: true}
	stuckAddr := serve(t, stuck)
	c := newTestClient(t, stuckAddr, serve(t, next))
	require.NoError(t, c.Register(testCtx(t)))

	done := make(chan error, 1)
	go func() {
		done <- c.ReportResult(testCtx(t), job.AttemptID{JobID: "job-1", Attempt: 1}, &job.Result{Success: true})
	}()
	<-stuck.resultStarted
	require.NoError(t, c.switchMaster(stuckAddr, ""))

	require.NoError(t, <-done)
	_, results := next.calls()
	assert.Equal(t, []string{"job-1"}, results)
}

// The leader removes a worker it has not heard from for too long, for example
// one that was paused. The next heartbeat must bring the worker back.
func TestClientRegistersAgainAfterRemoval(t *testing.T) {
	leader := &fakeMaster{leader: true}
	other := &fakeMaster{leader: true}
	c := newTestClient(t, serve(t, leader), serve(t, other))
	require.NoError(t, c.Register(testCtx(t)))

	leader.mu.Lock()
	leader.registered = nil
	leader.mu.Unlock()
	_, err := c.sendHeartbeat(testCtx(t), &proto.HeartbeatRequest{WorkerId: "worker-1"})
	require.NoError(t, err)

	registered, _ := leader.calls()
	assert.Equal(t, []string{"worker-1"}, registered)
	leader.mu.Lock()
	defer leader.mu.Unlock()
	assert.Equal(t, 1, leader.heartbeats, "the refused heartbeat is sent again")
	elsewhere, _ := other.calls()
	assert.Empty(t, elsewhere, "it stays with the leader that removed it")
}

// The leader pushes no job to a worker whose load equals its capacity.
func TestStoppingWorkerReportsNoFreeSlot(t *testing.T) {
	leader := &fakeMaster{leader: true}
	c := newTestClient(t, serve(t, leader))
	queue := NewJobQueue(NewExecutor("worker-1", zap.NewNop()), nil, 4, zap.NewNop())
	require.NoError(t, queue.Enqueue(context.Background(), sleepAttempt(1)))

	require.NoError(t, c.Heartbeat(testCtx(t), queue))
	assert.Equal(t, int32(1), leader.activeJobs)

	queue.StopAccepting()
	require.NoError(t, c.Heartbeat(testCtx(t), queue))
	assert.Equal(t, int32(4), leader.activeJobs)
}

func TestClientReturnsRejection(t *testing.T) {
	leader := &fakeMaster{leader: true, rejectResult: true}
	other := &fakeMaster{leader: true}
	c := newTestClient(t, serve(t, leader), serve(t, other))

	err := c.ReportResult(testCtx(t), job.AttemptID{JobID: "job-1", Attempt: 1}, &job.Result{Success: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "job not found")

	registered, _ := other.calls()
	assert.Empty(t, registered, "a leader's rejection must not send the worker to another master")
}
