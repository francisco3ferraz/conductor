package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/security"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestWorkerTakesJobsFromMastersOnly calls a worker directly with a certificate
// from the cluster CA, which every client of the cluster has too. Without a
// node's token the worker must refuse the job, and still take the master's. Only
// the worker runs in production mode, because in development tokens are optional.
func TestWorkerTakesJobsFromMastersOnly(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and a worker")
	}

	certs := newTestCerts(t)
	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	config, err := os.ReadFile(filepath.Join(runDir, "config", "dev.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(runDir, "config", "prod.yaml"), config, 0o600); err != nil {
		t.Fatal(err)
	}

	m := startMaster(t, bin, runDir, 1, "", certs, "JWT_ISSUER=token-test")
	waitForLeader(t, []*master{m}, 15*time.Second)
	workerPort := freePort(t)
	startWorker(t, bin, runDir, "worker-1", m.grpcAddr, workerPort, certs,
		"CONDUCTOR_PROFILE=production", "JWT_ISSUER=token-test", "WORKER_MAX_CONCURRENT_JOBS=5")
	waitForWorkers(t, m, 1, 15*time.Second)

	conn, err := grpc.NewClient(fmt.Sprintf("localhost:%d", workerPort), grpc.WithTransportCredentials(certs.clientCreds(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	assign := func(ctx context.Context) codes.Code {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		// The worker registers before it listens.
		_, err := proto.NewWorkerServiceClient(conn).AssignJob(ctx, &proto.AssignJobRequest{
			Job: &proto.Job{Id: "job-forged", Url: receiver.URL + "/hook", Body: []byte(webhookBody), Attempt: 1},
		}, grpc.WaitForReady(true))
		return status.Code(err)
	}
	auth := security.NewAuthManager(&security.JWTConfig{SecretKey: "failover-test-secret", Issuer: "token-test", Audience: "conductor-api"}, zap.NewNop())
	clientToken, err := auth.GenerateToken("someone", security.RoleClient, time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	if got := assign(t.Context()); got != codes.Unauthenticated {
		t.Errorf("a job without a token got %v, want %v", got, codes.Unauthenticated)
	}
	if got := assign(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+clientToken)); got != codes.PermissionDenied {
		t.Errorf("a job with a client's token got %v, want %v", got, codes.PermissionDenied)
	}

	id := submit(t, m, receiver)
	if got := waitForTerminal(t, m, id, 45*time.Second); got.Status != "completed" {
		t.Errorf("job %s ended %q, want \"completed\"", id, got.Status)
	}
	if got := receiver.timesReceived("job-forged"); got != 0 {
		t.Errorf("the refused webhook arrived %d times, want 0", got)
	}
}
