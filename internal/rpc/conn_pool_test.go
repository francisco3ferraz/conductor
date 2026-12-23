package rpc

import (
	"context"
	"net"
	"testing"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The pool never replaces a connection, so a peer that restarts on the same
// address must become reachable again through the one it already holds.
func TestConnPoolReachesRestartedPeer(t *testing.T) {
	start := func(addr string) (*grpc.Server, string) {
		l, err := net.Listen("tcp", addr)
		require.NoError(t, err)
		s := grpc.NewServer()
		proto.RegisterMasterServiceServer(s, &fakeMaster{leader: true})
		go func() { _ = s.Serve(l) }()
		t.Cleanup(s.Stop)
		return s, l.Addr().String()
	}
	pool := NewConnPool(insecure.NewCredentials())
	t.Cleanup(func() { assert.NoError(t, pool.Close()) })

	first, addr := start("127.0.0.1:0")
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
	start(addr)

	again, err := pool.Get(addr)
	require.NoError(t, err)
	assert.Same(t, conn, again)
	assert.Eventually(t, func() bool { return call() == nil }, 5*time.Second, 50*time.Millisecond)
}
