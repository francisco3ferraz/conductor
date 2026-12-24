package test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"google.golang.org/grpc/credentials/insecure"
)

// TestClusterAcrossHosts gives each node its own loopback address, standing
// in for its own machine: every node listens on all interfaces and is known
// to the others only by the host it advertises. Jobs must complete before and
// after the leader is killed.
func TestClusterAcrossHosts(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-master cluster")
	}

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)

	masters := make([]*master, 3)
	addrs := make([]string, 3)
	for i := range masters {
		joinAddr := ""
		if i > 0 {
			joinAddr = masters[0].grpcAddr
		}
		host := fmt.Sprintf("127.0.0.%d", i+2)
		raftPort := freePort(t)
		m := startMaster(t, bin, runDir, i+1, joinAddr, nil,
			fmt.Sprintf("BIND_ADDR=0.0.0.0:%d", raftPort), "ADVERTISE_HOST="+host)
		_, grpcPort, err := net.SplitHostPort(m.grpcAddr)
		if err != nil {
			t.Fatal(err)
		}
		m.grpcAddr = net.JoinHostPort(host, grpcPort)
		masters[i], addrs[i] = m, m.grpcAddr
		if i == 0 {
			waitForLeader(t, masters[:1], 15*time.Second)
		}
	}
	leader := waitForLeader(t, masters, 15*time.Second)
	waitForJoined(t, masters, 15*time.Second)

	workerPort := freePort(t)
	startWorker(t, bin, runDir, "worker-1", strings.Join(addrs, ","), workerPort, nil, "WORKER_ADVERTISE_HOST=127.0.0.5")
	waitForWorkers(t, leader, 1, 15*time.Second)
	if got, want := workerAddr(t, leader), fmt.Sprintf("127.0.0.5:%d", workerPort); got != want {
		t.Errorf("leader knows the worker as %q, want %q", got, want)
	}

	submitThroughFollower(t, masters, leader, receiver)

	stop(t, leader.cmd)
	var survivors []*master
	for _, m := range masters {
		if m != leader {
			survivors = append(survivors, m)
		}
	}
	leader = waitForLeader(t, survivors, 10*time.Second)
	waitForJoined(t, survivors, 10*time.Second) // a new leader announces its address only after winning
	submitThroughFollower(t, survivors, leader, receiver)
}

// submitThroughFollower submits a job to a master other than the leader,
// which must know the leader by its advertised address to forward the job, and
// requires the job to complete.
func submitThroughFollower(t *testing.T, masters []*master, leader *master, r *receiver) {
	t.Helper()
	var follower *master
	for _, m := range masters {
		if m != leader {
			follower = m
		}
	}
	id := submit(t, follower, r)
	if got := waitForTerminal(t, leader, id, 45*time.Second); got.Status != "completed" {
		t.Errorf("job %s ended %q, want \"completed\"", id, got.Status)
	}
	h, err := health(follower)
	if err != nil {
		t.Fatal(err)
	}
	if h.LeaderAddress != leader.grpcAddr {
		t.Errorf("follower %s reports the leader at %q, want %q", follower.nodeID, h.LeaderAddress, leader.grpcAddr)
	}
}

// workerAddr returns the address of the only worker m knows.
func workerAddr(t *testing.T, m *master) string {
	t.Helper()
	workers := listWorkers(t, m)
	if len(workers) != 1 {
		t.Fatalf("%s knows %d workers, want 1", m.nodeID, len(workers))
	}
	return workers[0].Address
}

func listWorkers(t *testing.T, m *master) []*proto.WorkerInfo {
	t.Helper()
	conn, err := dial(m, insecure.NewCredentials())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := proto.NewMasterServiceClient(conn).ListWorkers(ctx, &proto.ListWorkersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return resp.Workers
}
