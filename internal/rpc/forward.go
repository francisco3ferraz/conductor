package rpc

import (
	"context"
	"fmt"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"go.uber.org/zap"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// ClientForwarder handles forwarding requests to the leader
type ClientForwarder struct {
	conns  *ConnPool
	logger *zap.Logger
}

// NewClientForwarder creates a new request forwarder that dials the leader
// with creds
func NewClientForwarder(creds credentials.TransportCredentials, logger *zap.Logger) *ClientForwarder {
	return &ClientForwarder{conns: NewConnPool(creds), logger: logger}
}

// ForwardSubmitJob forwards a job submission request to the leader
func (f *ClientForwarder) ForwardSubmitJob(ctx context.Context, leaderAddr string, req *proto.SubmitJobRequest) (*proto.SubmitJobResponse, error) {
	f.logger.Info("Forwarding SubmitJob to leader",
		zap.String("leader", leaderAddr),
		zap.String("job_type", req.Type),
	)

	conn, err := f.conns.Get(leaderAddr)
	if err != nil {
		return nil, fmt.Errorf("cannot forward SubmitJob: %w", err)
	}

	client := proto.NewMasterServiceClient(conn)
	resp, err := client.SubmitJob(withCallerToken(ctx), req)
	if err != nil {
		return nil, fmt.Errorf("leader SubmitJob request failed: %w", err)
	}
	return resp, nil
}

// ForwardCancelJob forwards a job cancellation request to the leader
func (f *ClientForwarder) ForwardCancelJob(ctx context.Context, leaderAddr string, req *proto.CancelJobRequest) (*proto.CancelJobResponse, error) {
	f.logger.Info("Forwarding CancelJob to leader",
		zap.String("leader", leaderAddr),
		zap.String("job_id", req.JobId),
	)

	conn, err := f.conns.Get(leaderAddr)
	if err != nil {
		return nil, fmt.Errorf("cannot forward CancelJob: %w", err)
	}

	client := proto.NewMasterServiceClient(conn)
	resp, err := client.CancelJob(withCallerToken(ctx), req)
	if err != nil {
		return nil, fmt.Errorf("leader CancelJob request failed: %w", err)
	}
	return resp, nil
}

// withCallerToken passes the caller's token on to the leader, so the leader
// authenticates and authorizes the original caller, not this follower.
func withCallerToken(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	if tokens := md.Get("authorization"); len(tokens) > 0 {
		return metadata.AppendToOutgoingContext(ctx, "authorization", tokens[0])
	}
	return ctx
}

// Close closes all forwarding connections
func (f *ClientForwarder) Close() error {
	return f.conns.Close()
}
