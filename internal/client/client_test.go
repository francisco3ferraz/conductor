package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type MockMasterServer struct {
	proto.UnimplementedMasterServiceServer
	submitJobFunc    func(context.Context, *proto.SubmitJobRequest) (*proto.SubmitJobResponse, error)
	getJobStatusFunc func(context.Context, *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error)
	listJobsFunc     func(context.Context, *proto.ListJobsRequest) (*proto.ListJobsResponse, error)
	listDLQFunc      func(context.Context, *proto.ListDLQRequest) (*proto.ListDLQResponse, error)
	cancelJobFunc    func(context.Context, *proto.CancelJobRequest) (*proto.CancelJobResponse, error)
}

func (m *MockMasterServer) SubmitJob(ctx context.Context, req *proto.SubmitJobRequest) (*proto.SubmitJobResponse, error) {
	return m.submitJobFunc(ctx, req)
}

func (m *MockMasterServer) GetJobStatus(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
	if m.getJobStatusFunc != nil {
		return m.getJobStatusFunc(ctx, req)
	}
	return &proto.GetJobStatusResponse{
		Job: &proto.Job{
			Id:        req.JobId,
			Url:       "https://receiver.test/hook",
			Status:    "completed",
			Priority:  5,
			CreatedAt: timestamppb.Now(),
		},
	}, nil
}

func (m *MockMasterServer) ListJobs(ctx context.Context, req *proto.ListJobsRequest) (*proto.ListJobsResponse, error) {
	return m.listJobsFunc(ctx, req)
}

func (m *MockMasterServer) ListDLQ(ctx context.Context, req *proto.ListDLQRequest) (*proto.ListDLQResponse, error) {
	return m.listDLQFunc(ctx, req)
}

func (m *MockMasterServer) CancelJob(ctx context.Context, req *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
	return m.cancelJobFunc(ctx, req)
}

func startMockServer(t *testing.T, mock *MockMasterServer, opts ...grpc.ServerOption) string {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer(opts...)
	proto.RegisterMasterServiceServer(server, mock)

	go func() {
		if err := server.Serve(lis); err != nil {
			t.Logf("Server error: %v", err)
		}
	}()

	t.Cleanup(func() {
		server.Stop()
	})

	return lis.Addr().String()
}

func TestNew_RefusesTokenWithoutTLS(t *testing.T) {
	client, err := New("localhost:9000", WithToken("secret-token"))

	require.EqualError(t, err, "refusing to send the token over a plaintext connection: use WithTLS, or AllowPlaintextToken to accept the risk")
	assert.Nil(t, client)
}

func TestClient_SendsToken(t *testing.T) {
	// Borrow httptest's built-in certificate.
	httpsServer := httptest.NewTLSServer(nil)
	defer httpsServer.Close()
	serverTLS := grpc.Creds(credentials.NewServerTLSFromCert(&httpsServer.TLS.Certificates[0]))

	tests := []struct {
		name          string
		serverOptions []grpc.ServerOption
		clientOption  Option
	}{
		{"over TLS", []grpc.ServerOption{serverTLS}, WithTLS("", "", "", true)},
		{"over plaintext when allowed", nil, AllowPlaintextToken()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var authorization []string
			mock := &MockMasterServer{
				cancelJobFunc: func(ctx context.Context, req *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
					authorization = metadata.ValueFromIncomingContext(ctx, "authorization")
					return &proto.CancelJobResponse{}, nil
				},
			}
			addr := startMockServer(t, mock, tt.serverOptions...)

			client, err := New(addr, WithToken("secret-token"), tt.clientOption)
			require.NoError(t, err)
			defer client.Close()

			require.NoError(t, client.CancelJob(context.Background(), "job-123"))
			assert.Equal(t, []string{"Bearer secret-token"}, authorization)
		})
	}
}

func TestWithTLS_UsesEveryOptionGiven(t *testing.T) {
	// Borrow httptest's built-in certificate. It is its own CA, and is not
	// valid for 0.0.0.0, which Go dials as the local machine.
	httpsServer := httptest.NewTLSServer(nil)
	defer httpsServer.Close()
	pair := httpsServer.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	require.NoError(t, err)
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pair.Certificate[0]}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))

	cancelJob := func(t *testing.T, clientAuth tls.ClientAuthType, option Option) error {
		mock := &MockMasterServer{
			cancelJobFunc: func(context.Context, *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
				return &proto.CancelJobResponse{}, nil
			},
		}
		addr := startMockServer(t, mock, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: clientAuth})))
		_, port, err := net.SplitHostPort(addr)
		require.NoError(t, err)
		client, err := New("0.0.0.0:"+port, option)
		require.NoError(t, err)
		defer client.Close()
		return client.CancelJob(context.Background(), "job-123")
	}

	t.Run("certificate without a CA", func(t *testing.T) {
		assert.NoError(t, cancelJob(t, tls.RequireAnyClientCert, WithTLS("", certFile, keyFile, true)))
	})
	t.Run("skipVerify with only a CA", func(t *testing.T) {
		assert.NoError(t, cancelJob(t, tls.NoClientCert, WithTLS(certFile, "", "", true)))
	})
	t.Run("only a CA still verifies", func(t *testing.T) {
		assert.ErrorContains(t, cancelJob(t, tls.NoClientCert, WithTLS(certFile, "", "", false)), "failed to verify certificate")
	})
	t.Run("certificate without its key", func(t *testing.T) {
		_, err := New("localhost:9000", WithTLS(certFile, certFile, "", false))
		assert.EqualError(t, err, "failed to load client cert/key: open : no such file or directory")
	})
}

func TestClient_SubmitJob(t *testing.T) {
	var sent *proto.SubmitJobRequest
	mock := &MockMasterServer{
		submitJobFunc: func(ctx context.Context, req *proto.SubmitJobRequest) (*proto.SubmitJobResponse, error) {
			sent = req
			return &proto.SubmitJobResponse{JobId: "job-test-123"}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	jobID, err := client.SubmitJob(ctx, "https://receiver.test/hook", []byte(`{"n": 1}`), 5, 3)

	require.NoError(t, err)
	assert.Equal(t, "job-test-123", jobID)
	assert.Equal(t, "https://receiver.test/hook", sent.Url)
	assert.Equal(t, `{"n": 1}`, string(sent.Body))
	assert.Equal(t, int32(5), sent.Priority)
	assert.Equal(t, int32(3), sent.MaxAttempts)
}

func TestClient_SubmitJob_RPCError(t *testing.T) {
	mock := &MockMasterServer{
		submitJobFunc: func(ctx context.Context, req *proto.SubmitJobRequest) (*proto.SubmitJobResponse, error) {
			return nil, status.Error(codes.Internal, "internal server error")
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	jobID, err := client.SubmitJob(ctx, "https://receiver.test/hook", []byte("{}"), 5, 3)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to submit job")
	assert.Empty(t, jobID)
}

func TestClient_GetJobStatus(t *testing.T) {
	mock := &MockMasterServer{}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.GetJobStatus(ctx, "job-123")

	assert.NoError(t, err)
	assert.NotNil(t, job)
	assert.Equal(t, "job-123", job.Id)
	assert.Equal(t, "https://receiver.test/hook", job.Url)
	assert.Equal(t, "completed", job.Status)
}

func TestClient_GetJobStatus_NotFound(t *testing.T) {
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			return nil, status.Error(codes.NotFound, "job not found")
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.GetJobStatus(ctx, "non-existent")

	assert.Error(t, err)
	assert.Nil(t, job)
	assert.Contains(t, err.Error(), "failed to get job status")
}

func TestClient_ListJobs(t *testing.T) {
	var sent *proto.ListJobsRequest
	mock := &MockMasterServer{
		listJobsFunc: func(ctx context.Context, req *proto.ListJobsRequest) (*proto.ListJobsResponse, error) {
			sent = req
			return &proto.ListJobsResponse{Jobs: []*proto.Job{{Id: "job-1"}, {Id: "job-2"}}, Total: 22}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	jobs, total, err := client.ListJobs(ctx, 2)

	require.NoError(t, err)
	assert.Equal(t, int32(2), sent.Limit)
	require.Len(t, jobs, 2)
	assert.Equal(t, int32(22), total)
	assert.Equal(t, "job-1", jobs[0].Id)
	assert.Equal(t, "job-2", jobs[1].Id)
}

func TestClient_ListJobs_Error(t *testing.T) {
	mock := &MockMasterServer{
		listJobsFunc: func(ctx context.Context, req *proto.ListJobsRequest) (*proto.ListJobsResponse, error) {
			return nil, status.Error(codes.Internal, "database error")
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	jobs, total, err := client.ListJobs(ctx, 10)

	assert.Error(t, err)
	assert.Nil(t, jobs)
	assert.Equal(t, int32(0), total)
}

func TestClient_ListDLQ(t *testing.T) {
	var sent *proto.ListDLQRequest
	mock := &MockMasterServer{
		listDLQFunc: func(ctx context.Context, req *proto.ListDLQRequest) (*proto.ListDLQResponse, error) {
			sent = req
			return &proto.ListDLQResponse{Jobs: []*proto.Job{{Id: "job-1"}, {Id: "job-2"}}, Total: 22}, nil
		},
	}
	client, err := New(startMockServer(t, mock))
	require.NoError(t, err)
	defer client.Close()

	jobs, total, err := client.ListDLQ(context.Background(), 2)

	require.NoError(t, err)
	assert.Equal(t, int32(2), sent.Limit)
	require.Len(t, jobs, 2)
	assert.Equal(t, "job-1", jobs[0].Id)
	assert.Equal(t, "job-2", jobs[1].Id)
	assert.Equal(t, int32(22), total)
}

func TestClient_CancelJob(t *testing.T) {
	var sent *proto.CancelJobRequest
	mock := &MockMasterServer{
		cancelJobFunc: func(ctx context.Context, req *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
			sent = req
			return &proto.CancelJobResponse{}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	err = client.CancelJob(ctx, "job-123")

	require.NoError(t, err)
	assert.Equal(t, "job-123", sent.JobId)
}

func TestClient_CancelJob_RPCError(t *testing.T) {
	mock := &MockMasterServer{
		cancelJobFunc: func(ctx context.Context, req *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
			return nil, status.Error(codes.NotFound, "job not found")
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	err = client.CancelJob(ctx, "non-existent")

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to cancel job")
}

func TestClient_WaitForJobCompletion_Completed(t *testing.T) {
	callCount := 0
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			callCount++
			status := "assigned"
			if callCount >= 3 {
				status = "completed"
			}
			return &proto.GetJobStatusResponse{
				Job: &proto.Job{
					Id:     req.JobId,
					Status: status,
				},
			}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.WaitForJobCompletion(ctx, "job-123", 10*time.Millisecond)

	assert.NoError(t, err)
	assert.NotNil(t, job)
	assert.Equal(t, "completed", job.Status)
	assert.GreaterOrEqual(t, callCount, 3)
}

func TestClient_WaitForJobCompletion_Failed(t *testing.T) {
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			return &proto.GetJobStatusResponse{
				Job: &proto.Job{
					Id:           req.JobId,
					Status:       "failed",
					ErrorMessage: "execution error",
				},
			}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.WaitForJobCompletion(ctx, "job-123", 10*time.Millisecond)

	assert.NoError(t, err)
	assert.NotNil(t, job)
	assert.Equal(t, "failed", job.Status)
}

func TestClient_WaitForJobCompletion_Cancelled(t *testing.T) {
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			return &proto.GetJobStatusResponse{
				Job: &proto.Job{
					Id:     req.JobId,
					Status: "cancelled",
				},
			}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.WaitForJobCompletion(ctx, "job-123", 10*time.Millisecond)

	assert.NoError(t, err)
	assert.NotNil(t, job)
	assert.Equal(t, "cancelled", job.Status)
}

func TestClient_WaitForJobCompletion_ContextCancelled(t *testing.T) {
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			return &proto.GetJobStatusResponse{
				Job: &proto.Job{
					Id:     req.JobId,
					Status: "assigned",
				},
			}, nil
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	job, err := client.WaitForJobCompletion(ctx, "job-123", 10*time.Millisecond)

	assert.Error(t, err)
	assert.Nil(t, job)
	assert.Contains(t, err.Error(), "deadline exceeded")
}

func TestClient_WaitForJobCompletion_SurvivesAnElection(t *testing.T) {
	calls := 0
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			calls++
			if calls == 1 {
				return nil, status.Error(codes.Unavailable, "no leader available")
			}
			return &proto.GetJobStatusResponse{Job: &proto.Job{Id: req.JobId, Status: "completed"}}, nil
		},
	}
	client, err := New(startMockServer(t, mock))
	require.NoError(t, err)
	defer client.Close()

	job, err := client.WaitForJobCompletion(context.Background(), "job-123", 10*time.Millisecond)

	require.NoError(t, err)
	assert.Equal(t, "completed", job.Status)
}

func TestClient_WaitForJobCompletion_GetStatusError(t *testing.T) {
	mock := &MockMasterServer{
		getJobStatusFunc: func(ctx context.Context, req *proto.GetJobStatusRequest) (*proto.GetJobStatusResponse, error) {
			return nil, status.Error(codes.Internal, "server error")
		},
	}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)
	defer client.Close()

	ctx := context.Background()
	job, err := client.WaitForJobCompletion(ctx, "job-123", 10*time.Millisecond)

	assert.Error(t, err)
	assert.Nil(t, job)
	assert.Contains(t, err.Error(), "failed to get job status")
}

func TestClient_Close(t *testing.T) {
	mock := &MockMasterServer{}
	addr := startMockServer(t, mock)

	client, err := New(addr)
	require.NoError(t, err)

	err = client.Close()
	assert.NoError(t, err)

	ctx := context.Background()
	_, err = client.GetJobStatus(ctx, "job-123")
	assert.Error(t, err)
}
