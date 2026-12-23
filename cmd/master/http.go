package main

import (
	"encoding/json"
	"net/http"

	"github.com/francisco3ferraz/conductor/internal/consensus"
	"go.uber.org/zap"
)

func healthHandler(logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("OK")); err != nil {
			logger.Error("Failed to write health response", zap.Error(err))
		}
	}
}

// readyHandler reports ready once this node knows a Raft leader: without one
// it can neither apply writes nor forward them.
func readyHandler(logger *zap.Logger, raftNode *consensus.RaftNode) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if raftNode.Leader() == "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			if _, err := w.Write([]byte("NOT READY")); err != nil {
				logger.Error("Failed to write not ready response", zap.Error(err))
			}
			return
		}

		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("READY")); err != nil {
			logger.Error("Failed to write ready response", zap.Error(err))
		}
	}
}

func clusterStatusHandler(logger *zap.Logger, raftNode *consensus.RaftNode) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		status := map[string]any{
			"state":  raftNode.State().String(),
			"leader": raftNode.Leader(),
			"stats":  raftNode.Stats(),
		}

		configuration, err := raftNode.Configuration()
		if err != nil {
			logger.Error("Failed to get Raft configuration", zap.Error(err))
			status["error"] = err.Error()
		} else {
			servers := make([]map[string]string, 0, len(configuration.Servers))
			for _, server := range configuration.Servers {
				servers = append(servers, map[string]string{
					"id":       string(server.ID),
					"address":  string(server.Address),
					"suffrage": server.Suffrage.String(),
				})
			}
			status["servers"] = servers
		}

		if err := json.NewEncoder(w).Encode(status); err != nil {
			logger.Error("Failed to encode cluster status", zap.Error(err))
			w.WriteHeader(http.StatusInternalServerError)
		}
	}
}
