package rpc

import (
	"context"
	"testing"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/worker"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAssignJobRefusesWhatItCannotParse(t *testing.T) {
	exec := worker.NewExecutor("worker-1", zap.NewNop())
	queue := worker.NewJobQueue(exec, nil, 1, zap.NewNop()) // not started: jobs stay queued
	s := NewWorkerServer(exec, queue, zap.NewNop())

	for _, bad := range []*proto.Job{
		{Id: "bad-type", Type: "mine_bitcoin", Status: "assigned"},
		{Id: "bad-status", Type: "test_sleep", Status: "paused"},
	} {
		_, err := s.AssignJob(context.Background(), &proto.AssignJobRequest{Job: bad})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), bad.Id)
	}
	assert.Empty(t, queue.HeldJobIDs())

	resp, err := s.AssignJob(context.Background(), &proto.AssignJobRequest{Job: &proto.Job{Id: "good", Type: "test_sleep", Status: "assigned"}})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)
	assert.Equal(t, []string{"good"}, queue.HeldJobIDs())
}
