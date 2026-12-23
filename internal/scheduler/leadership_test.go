package scheduler

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"github.com/francisco3ferraz/conductor/internal/metrics"
	"github.com/francisco3ferraz/conductor/internal/storage"
	"github.com/hashicorp/raft"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials/insecure"
)

func TestLoadWorkersFromRaft(t *testing.T) {
	m := metrics.NewMetricsWithRegistry(prometheus.NewRegistry(), "test")
	fsm := consensus.NewFSM(m, zap.NewNop())
	payload, err := json.Marshal(consensus.RegisterWorkerPayload{Worker: &storage.WorkerInfo{
		ID: "worker-1", Address: "localhost:9001", MaxConcurrentJobs: 4, Status: "active",
	}})
	require.NoError(t, err)
	data, err := json.Marshal(consensus.Command{Type: consensus.CommandRegisterWorker, Payload: payload})
	require.NoError(t, err)
	require.Nil(t, fsm.Apply(&raft.Log{Data: data}))

	s := NewScheduler(context.Background(), nil, fsm, testConfig(), insecure.NewCredentials(), m, zap.NewNop())
	// Left over from an earlier term as leader; Raft no longer lists it.
	s.registry.Register("worker-gone", "localhost:9999", 2)
	s.failureDetector.RegisterWorker(&storage.WorkerInfo{ID: "worker-gone"})

	s.loadWorkersFromRaft()

	workers := s.registry.List()
	require.Len(t, workers, 1)
	assert.Equal(t, "worker-1", workers[0].ID)
	assert.Equal(t, "localhost:9001", workers[0].Address)
	assert.Equal(t, 4, workers[0].MaxConcurrentJobs)
	assert.Equal(t, "active", workers[0].Status)

	_, monitored := s.failureDetector.GetWorkerHealth("worker-1")
	assert.True(t, monitored, "worker-1 must be watched for failure")
	_, monitored = s.failureDetector.GetWorkerHealth("worker-gone")
	assert.False(t, monitored, "worker-gone must no longer be watched")
}
