package rpc

import (
	"context"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// forwardedKey marks a call that another master already forwarded. Right after
// an election two masters can each believe the other leads, and would
// otherwise pass the call back and forth.
const forwardedKey = "conductor-forwarded"

// forward sends a client call this master received as a follower to the leader
// and returns the leader's answer, with its error code.
func forward[Req, Resp any](ctx context.Context, s *MasterServer, req *Req, call func(proto.MasterServiceClient, context.Context, *Req, ...grpc.CallOption) (*Resp, error)) (*Resp, error) {
	in, _ := metadata.FromIncomingContext(ctx)
	if len(in.Get(forwardedKey)) > 0 {
		return nil, status.Error(codes.Unavailable, "leader changed while the call was being forwarded")
	}
	leader := s.leaderGRPCAddr()
	if leader == "" {
		return nil, status.Error(codes.Unavailable, "no leader available")
	}
	conn, err := s.masterConns.Get(leader)
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}

	out := metadata.Pairs(forwardedKey, "true")
	// The leader authenticates the original caller, not this follower.
	out.Set("authorization", in.Get("authorization")...)
	return call(proto.NewMasterServiceClient(conn), metadata.NewOutgoingContext(ctx, out), req)
}
