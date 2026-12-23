package worker

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestHeartbeatReportsHeldJobsAsLoad(t *testing.T) {
	held := []*proto.JobAttempt{{JobId: "job-a", Attempt: 1}, {JobId: "job-b", Attempt: 2}, {JobId: "job-c", Attempt: 1}}
	running := []*proto.JobAttempt{{JobId: "job-a", Attempt: 1}}
	var sent *proto.HeartbeatRequest
	h := newHeartbeatSender("worker-1",
		func(_ context.Context, req *proto.HeartbeatRequest) error { sent = req; return nil },
		time.Second,
		func() []*proto.JobAttempt { return held },
		func() []*proto.JobAttempt { return running },
		func() int { return 3 },
		zap.NewNop(),
	)

	require.NoError(t, h.send(context.Background()))

	assert.Equal(t, "worker-1", sent.WorkerId)
	assert.Equal(t, int32(3), sent.Stats.ActiveJobs)
	assert.Equal(t, held, sent.Held)
	assert.Equal(t, running, sent.Running)
}

func TestStoppingWorkerLogsTheLoadItReports(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	c := newTestClient(t, serve(t, &fakeMaster{leader: true}))
	c.logger = zap.New(core)
	queue := NewJobQueue(NewExecutor("worker-1", zap.NewNop()), nil, 4, zap.NewNop())
	queue.StopAccepting()

	require.NoError(t, c.Heartbeat(testCtx(t), queue))

	sent := logs.FilterMessage("Heartbeat sent").All()
	require.Len(t, sent, 1)
	assert.Equal(t, map[string]any{"worker_id": "worker-1", "active_jobs": int32(4)}, sent[0].ContextMap())
}
