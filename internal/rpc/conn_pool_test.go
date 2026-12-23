package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// peer accepts every worker that registers.
type peer struct {
	proto.UnimplementedMasterServiceServer
}

func (peer) RegisterWorker(context.Context, *proto.RegisterWorkerRequest) (*proto.RegisterWorkerResponse, error) {
	return &proto.RegisterWorkerResponse{Success: true}, nil
}

func startPeer(t *testing.T, addr string) (*grpc.Server, string) {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	s := grpc.NewServer()
	proto.RegisterMasterServiceServer(s, peer{})
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return s, l.Addr().String()
}

// The pool never replaces a connection, so a peer that restarts on the same
// address must become reachable again through the one it already holds.
func TestConnPoolReachesRestartedPeer(t *testing.T) {
	pool := NewConnPool(insecure.NewCredentials())
	t.Cleanup(func() { assert.NoError(t, pool.Close()) })

	first, addr := startPeer(t, "127.0.0.1:0")
	conn, err := pool.Get(addr)
	require.NoError(t, err)
	call := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err := proto.NewMasterServiceClient(conn).RegisterWorker(ctx, &proto.RegisterWorkerRequest{WorkerId: "worker-1"})
		return err
	}
	require.NoError(t, call())

	first.Stop()
	require.Error(t, call())
	startPeer(t, addr)

	again, err := pool.Get(addr)
	require.NoError(t, err)
	assert.Same(t, conn, again)
	assert.Eventually(t, func() bool { return call() == nil }, 5*time.Second, 50*time.Millisecond)
}

// localhost comes from /etc/hosts, so no call to it needs the DNS server.
func TestCallsDoNotWaitForDNS(t *testing.T) {
	original := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = original })
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	_, addr := startPeer(t, "127.0.0.1:0")
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	pool := NewConnPool(insecure.NewCredentials())
	t.Cleanup(func() { assert.NoError(t, pool.Close()) })
	conn, err := pool.Get(net.JoinHostPort("localhost", port))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err = proto.NewMasterServiceClient(conn).RegisterWorker(ctx, &proto.RegisterWorkerRequest{WorkerId: "worker-1"})

	assert.NoError(t, err)
}
