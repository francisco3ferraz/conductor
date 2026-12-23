package master

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/francisco3ferraz/conductor/internal/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// newPair returns the leader and the follower of a two-node Raft cluster, and
// a client connected to the follower only.
func newPair(t *testing.T) (leader, follower *Server, viaFollower proto.MasterServiceClient) {
	t.Helper()
	leader, _ = newLeaderMaster(t)
	followerRaft := deadAddr(t)
	follower = newMaster(t, "node-2", followerRaft, false)
	require.NoError(t, leader.raftNode.AddVoter("node-2", followerRaft, 0, 5*time.Second))
	announceLeader(t, leader, follower, serve(t, leader))

	conns := rpc.NewConnPool(insecure.NewCredentials())
	t.Cleanup(func() { _ = conns.Close() })
	conn, err := conns.Get(serve(t, follower))
	require.NoError(t, err)
	return leader, follower, proto.NewMasterServiceClient(conn)
}

// announceLeader publishes grpcAddr as the leader's and waits until the
// follower knows it.
func announceLeader(t *testing.T, leader, follower *Server, grpcAddr string) {
	t.Helper()
	require.NoError(t, leader.applier.SetLeader("node-1", grpcAddr))
	require.Eventually(t, func() bool { return follower.leaderGRPCAddr() == grpcAddr }, 5*time.Second, time.Millisecond)
}

func TestFollowerReadsSeeEveryFinishedWrite(t *testing.T) {
	leader, _, viaFollower := newPair(t)

	for i := range 20 {
		id := assignJob(t, leader)
		resp, err := viaFollower.GetJobStatus(testCtx(t), &proto.GetJobStatusRequest{JobId: id})
		require.NoError(t, err)
		assert.Equal(t, "assigned", resp.Job.Status)

		list, err := viaFollower.ListJobs(testCtx(t), &proto.ListJobsRequest{})
		require.NoError(t, err)
		assert.Equal(t, int32(i+1), list.Total)
	}
}

func TestFollowerForwardsDLQCalls(t *testing.T) {
	leader, _, viaFollower := newPair(t)
	require.NoError(t, leader.applier.SubmitJob(&job.Job{ID: "job-1", MaxRetries: 1}))
	require.NoError(t, leader.applier.RegisterWorker(&consensus.WorkerInfo{ID: "worker-1"}))
	assigned, err := leader.applier.AssignJob("job-1", "worker-1")
	require.NoError(t, err)
	require.NoError(t, leader.applier.FailJob(assigned.AttemptID(), "worker-1", "boom"))

	dlq, err := viaFollower.ListDLQ(testCtx(t), &proto.ListDLQRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), dlq.Total)
	assert.Equal(t, "job-1", dlq.Jobs[0].Id)

	retry, err := viaFollower.RetryFromDLQ(testCtx(t), &proto.RetryFromDLQRequest{JobId: "job-1"})
	require.NoError(t, err)
	assert.True(t, retry.Success)
	j, err := leader.fsm.GetJob("job-1")
	require.NoError(t, err)
	assert.Equal(t, job.StatusPending, j.Status)
}

func TestFollowerKeepsTheLeadersErrorCode(t *testing.T) {
	leader, _, viaFollower := newPair(t)
	id := assignJob(t, leader)
	require.NoError(t, leader.applier.CompleteJob(job.AttemptID{JobID: id, Attempt: 1}, "worker-1", &job.Result{Success: true}))

	_, err := viaFollower.GetJobStatus(testCtx(t), &proto.GetJobStatusRequest{JobId: "nope"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = viaFollower.CancelJob(testCtx(t), &proto.CancelJobRequest{JobId: id})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	_, err = viaFollower.SubmitJob(testCtx(t), &proto.SubmitJobRequest{Type: "mine_bitcoin"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// tokenRecorder is a leader that records the token of each status call.
type tokenRecorder struct {
	proto.UnimplementedMasterServiceServer
	mu     sync.Mutex
	tokens []string
}

func (r *tokenRecorder) GetJobStatus(ctx context.Context, _ *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens = append(r.tokens, md.Get("authorization")...)
	return &proto.GetJobStatusResponse{}, nil
}

// The leader must authenticate the original caller, not the follower.
func TestFollowerForwardsTheCallersToken(t *testing.T) {
	leader, follower, viaFollower := newPair(t)
	recorder := &tokenRecorder{}
	announceLeader(t, leader, follower, serve(t, recorder))

	ctx := metadata.AppendToOutgoingContext(testCtx(t), "authorization", "Bearer alice")
	_, err := viaFollower.GetJobStatus(ctx, &proto.GetJobStatusRequest{JobId: "job-1"})

	require.NoError(t, err)
	assert.Equal(t, []string{"Bearer alice"}, recorder.tokens)
}

// A stale announcement can make a follower forward to a node that is not the
// leader; here it forwards to itself.
func TestForwardedCallIsNotForwardedAgain(t *testing.T) {
	leader, follower, _ := newPair(t)
	announceLeader(t, leader, follower, serve(t, follower))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := follower.CancelJob(ctx, &proto.CancelJobRequest{JobId: "job-1"})

	assert.Equal(t, codes.Unavailable, status.Code(err))
}

func TestLeaderWithoutAMajorityRefusesToRead(t *testing.T) {
	leader, follower, _ := newPair(t)
	id := assignJob(t, leader)
	require.NoError(t, follower.raftNode.Shutdown())
	require.True(t, leader.raftNode.IsLeader(), "it has not noticed yet")

	_, err := leader.GetJobStatus(testCtx(t), &proto.GetJobStatusRequest{JobId: id})

	assert.Equal(t, codes.Unavailable, status.Code(err))
}

func TestCallsAreUnavailableWithoutALeader(t *testing.T) {
	s := newMaster(t, "node-1", deadAddr(t), false)
	ctx := context.Background()
	code := func(_ any, err error) codes.Code { return status.Code(err) }

	for name, got := range map[string]codes.Code{
		"SubmitJob":    code(s.SubmitJob(ctx, &proto.SubmitJobRequest{Type: "test_sleep"})),
		"GetJobStatus": code(s.GetJobStatus(ctx, &proto.GetJobStatusRequest{JobId: "job-1"})),
		"ListJobs":     code(s.ListJobs(ctx, &proto.ListJobsRequest{})),
		"CancelJob":    code(s.CancelJob(ctx, &proto.CancelJobRequest{JobId: "job-1"})),
		"ListDLQ":      code(s.ListDLQ(ctx, &proto.ListDLQRequest{})),
		"RetryFromDLQ": code(s.RetryFromDLQ(ctx, &proto.RetryFromDLQRequest{JobId: "job-1"})),
	} {
		assert.Equal(t, codes.Unavailable, got, name)
	}
}
