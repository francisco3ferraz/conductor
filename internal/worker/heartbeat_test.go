package worker

import (
	"context"
	"testing"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// The leader's least-loaded policy reads ActiveJobs, so it must count every
// job the worker holds, not just the one executing.
func TestHeartbeatReportsHeldJobsAsLoad(t *testing.T) {
	held := []*proto.JobAttempt{{JobId: "job-a", Attempt: 1}, {JobId: "job-b", Attempt: 2}, {JobId: "job-c", Attempt: 1}}
	running := []*proto.JobAttempt{{JobId: "job-a", Attempt: 1}}
	var sent *proto.HeartbeatRequest
	h := NewHeartbeatSender("worker-1",
		func(_ context.Context, req *proto.HeartbeatRequest) error { sent = req; return nil },
		time.Second,
		func() []*proto.JobAttempt { return held },
		func() []*proto.JobAttempt { return running },
		zap.NewNop(),
	)

	require.NoError(t, h.send(context.Background()))

	assert.Equal(t, "worker-1", sent.WorkerId)
	assert.Equal(t, int32(3), sent.Stats.ActiveJobs)
	assert.Equal(t, held, sent.Held)
	assert.Equal(t, running, sent.Running)
}
