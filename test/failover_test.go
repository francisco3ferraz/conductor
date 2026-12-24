// Package test holds end-to-end tests that run the real master and worker
// binaries as separate processes.
package test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"github.com/francisco3ferraz/conductor/internal/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const repoRoot = ".."

type master struct {
	nodeID   string
	grpcAddr string
	raftAddr string
	cmd      *exec.Cmd
	certs    *testCerts // nil: the cluster runs without TLS
}

// TestLeaderFailover kills the Raft leader of a 3-master cluster and requires
// that the cluster keeps delivering webhooks: the one submitted just before the
// kill and new ones submitted to either survivor all arrive.
func TestLeaderFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-master cluster")
	}

	receiver := newReceiver(t)
	leader, followers := startCluster(t, buildBinaries(t), newRunDir(t, receiver))

	beforeDeath := submit(t, leader, receiver)
	stop(t, leader.cmd)

	newLeader := requireFailover(t, followers, receiver)
	checkDelivered(t, newLeader, receiver, beforeDeath)
}

// startCluster starts 3 masters and a worker, and returns once all have joined.
func startCluster(t *testing.T, bin, runDir string) (leader *master, followers []*master) {
	t.Helper()
	masters := make([]*master, 3)
	for i := range masters {
		joinAddr := ""
		if i > 0 {
			joinAddr = masters[0].grpcAddr
		}
		masters[i] = startMaster(t, bin, runDir, i+1, joinAddr, nil)
		// A node joins by calling the leader, so the first one must lead before the others start.
		if i == 0 {
			waitForLeader(t, masters[:1], 15*time.Second)
		}
	}
	leader = waitForLeader(t, masters, 15*time.Second)
	if leader != masters[0] {
		t.Fatalf("expected bootstrap node %s to lead, got %s", masters[0].nodeID, leader.nodeID)
	}
	// Until every node has joined, losing the leader can leave no majority.
	waitForJoined(t, masters, 15*time.Second)

	masterAddrs := ""
	for i, m := range masters {
		if i > 0 {
			masterAddrs += ","
		}
		masterAddrs += m.grpcAddr
	}
	startWorker(t, bin, runDir, "worker-1", masterAddrs, freePort(t), nil)
	waitForWorkers(t, leader, 1, 15*time.Second)
	return leader, masters[1:]
}

// requireFailover requires that one of the survivors takes the lead, and that a
// webhook submitted to each of them arrives. It returns the new leader.
func requireFailover(t *testing.T, survivors []*master, receiver *receiver) *master {
	t.Helper()
	leader := waitForLeader(t, survivors, 10*time.Second)
	waitForJoined(t, survivors, 10*time.Second) // a new leader announces its address only after winning
	var ids []string
	for _, m := range survivors {
		ids = append(ids, submit(t, m, receiver))
	}
	checkDelivered(t, leader, receiver, ids...)
	return leader
}

func checkDelivered(t *testing.T, m *master, receiver *receiver, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if got := waitForTerminal(t, m, id, 45*time.Second); got.Status != "completed" {
			t.Errorf("job %s ended %q, want \"completed\"", id, got.Status)
		}
		if receiver.timesReceived(id) == 0 {
			t.Errorf("webhook %s did not arrive", id)
		}
	}
}

// TestWorkerFailover kills a worker while the receiver holds its request. The
// other worker must send the webhook again.
func TestWorkerFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and two workers")
	}

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	m := startMaster(t, bin, runDir, 1, "", nil)
	waitForLeader(t, []*master{m}, 15*time.Second)

	workers := map[string]*exec.Cmd{
		"worker-1": startWorker(t, bin, runDir, "worker-1", m.grpcAddr, freePort(t), nil),
		"worker-2": startWorker(t, bin, runDir, "worker-2", m.grpcAddr, freePort(t), nil),
	}
	waitForWorkers(t, m, 2, 15*time.Second)

	held := receiver.holdRequests()
	id := submit(t, m, receiver)
	waitForRequest(t, held, id, 10*time.Second)
	first := assignedTo(t, m, id)
	stop(t, workers[first])
	receiver.answerRequests()

	// The worker is removed 10-11s after its last heartbeat (dev timeout). The
	// job is then due at once, but may wait 2s for a scheduling pass.
	j := waitForTerminal(t, m, id, 30*time.Second)
	if j.Status != "completed" {
		t.Fatalf("job %s ended %q, want \"completed\"", id, j.Status)
	}
	if j.AssignedTo == first {
		t.Errorf("job %s completed on %s, the worker that was killed", id, first)
	}
	if got := receiver.timesReceived(id); got != 2 {
		t.Errorf("webhook %s arrived %d times, want 2 with the same ID", id, got)
	}
}

// TestFailedWebhookIsSentAgain has the receiver fail a webhook twice before it
// accepts it. Every request must carry the same ID, and none may follow the last.
func TestFailedWebhookIsSentAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and a worker")
	}

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	m := startMaster(t, bin, runDir, 1, "", nil, "SCHEDULER_FIRST_RETRY_WAIT=100ms")
	waitForLeader(t, []*master{m}, 15*time.Second)
	startWorker(t, bin, runDir, "worker-1", m.grpcAddr, freePort(t), nil)
	waitForWorkers(t, m, 1, 15*time.Second)

	held := receiver.holdRequests()
	id := submit(t, m, receiver)
	for _, code := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusOK} {
		waitForRequest(t, held, id, 10*time.Second).answer <- code
	}

	j := waitForTerminal(t, m, id, 10*time.Second)
	if j.Status != "completed" || j.FailedAttempts != 2 || j.ErrorMessage != "" {
		t.Errorf("job %s ended %q after %d failed attempts with error %q, want \"completed\" after 2 with none", id, j.Status, j.FailedAttempts, j.ErrorMessage)
	}
	if got := receiver.timesReceived(id); got != 3 {
		t.Errorf("webhook %s arrived %d times, want 3", id, got)
	}
}

// TestDeadLetteredWebhookIsRetried has the receiver fail every attempt of a
// webhook and then recover. The webhook must be listed as dead-lettered until it
// is retried, and then arrive with the same ID.
func TestDeadLetteredWebhookIsRetried(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and a worker")
	}

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	m := startMaster(t, bin, runDir, 1, "", nil, "SCHEDULER_FIRST_RETRY_WAIT=100ms")
	waitForLeader(t, []*master{m}, 15*time.Second)
	startWorker(t, bin, runDir, "worker-1", m.grpcAddr, freePort(t), nil)
	waitForWorkers(t, m, 1, 15*time.Second)

	held := receiver.holdRequests()
	id := submit(t, m, receiver)
	for range 3 { // submit allows 3 attempts
		waitForRequest(t, held, id, 10*time.Second).answer <- http.StatusInternalServerError
	}
	if j := waitForTerminal(t, m, id, 10*time.Second); j.Status != "failed" {
		t.Fatalf("job %s ended %q, want \"failed\"", id, j.Status)
	}

	c, err := client.New(m.grpcAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	jobs, total, err := c.ListDLQ(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || total != 1 {
		t.Fatalf("dead-letter queue lists %d of %d jobs, want 1 of 1", len(jobs), total)
	}
	const wantError = "receiver answered with status 500"
	if j := jobs[0]; j.Id != id || j.FailedAttempts != 3 || j.ErrorMessage != wantError {
		t.Errorf("dead-letter queue has job %s with %d failed attempts and error %q, want %s with 3 and %q", j.Id, j.FailedAttempts, j.ErrorMessage, id, wantError)
	}

	if err := c.RetryFromDLQ(ctx, id); err != nil {
		t.Fatal(err)
	}
	waitForRequest(t, held, id, 10*time.Second).answer <- http.StatusOK
	if j := waitForTerminal(t, m, id, 10*time.Second); j.Status != "completed" {
		t.Errorf("job %s ended %q after the retry, want \"completed\"", id, j.Status)
	}
	jobs, total, err = c.ListDLQ(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 || total != 0 {
		t.Errorf("dead-letter queue lists %d of %d jobs after the retry, want none", len(jobs), total)
	}
}

// TestStoppingWorkerDeliversItsResult asks a worker to stop while the receiver
// holds its request. That attempt must complete, and a webhook submitted
// meanwhile must go straight to the other worker.
func TestStoppingWorkerDeliversItsResult(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and two workers")
	}

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	m := startMaster(t, bin, runDir, 1, "", nil)
	waitForLeader(t, []*master{m}, 15*time.Second)

	workers := map[string]*exec.Cmd{
		"worker-1": startWorker(t, bin, runDir, "worker-1", m.grpcAddr, freePort(t), nil),
		"worker-2": startWorker(t, bin, runDir, "worker-2", m.grpcAddr, freePort(t), nil),
	}
	waitForWorkers(t, m, 2, 15*time.Second)

	held := receiver.holdRequests()
	id := submit(t, m, receiver)
	request := waitForRequest(t, held, id, 10*time.Second)
	receiver.answerRequests()
	stopping := assignedTo(t, m, id)
	if err := workers[stopping].Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waitForStopping(t, m, stopping, 3*time.Second)
	during := submit(t, m, receiver)
	request.answer <- http.StatusOK

	j := waitForTerminal(t, m, id, 30*time.Second)
	if j.Status != "completed" || j.AssignedTo != stopping || j.Attempt != 1 {
		t.Errorf("job %s ended %q on %s in attempt %d, want \"completed\" on %s in attempt 1", id, j.Status, j.AssignedTo, j.Attempt, stopping)
	}
	j = waitForTerminal(t, m, during, 30*time.Second)
	if j.Status != "completed" || j.AssignedTo == stopping || j.Attempt != 1 {
		t.Errorf("job %s ended %q on %s in attempt %d, want \"completed\" on the other worker in attempt 1", during, j.Status, j.AssignedTo, j.Attempt)
	}
	if err := workers[stopping].Wait(); err != nil {
		t.Errorf("stopped worker: %v", err)
	}
}

// TestPausedWorkerGetsWorkAgain suspends the only worker until the leader
// removes it, then resumes it: it must register again by itself and run a job.
func TestPausedWorkerGetsWorkAgain(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a master and a worker")
	}
	t.Setenv("WORKER_HEARTBEAT_INTERVAL", "500ms")
	t.Setenv("WORKER_HEARTBEAT_TIMEOUT", "2s")

	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)
	m := startMaster(t, bin, runDir, 1, "", nil)
	waitForLeader(t, []*master{m}, 15*time.Second)
	worker := startWorker(t, bin, runDir, "worker-1", m.grpcAddr, freePort(t), nil)
	waitForWorkers(t, m, 1, 15*time.Second)

	if err := worker.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	waitForWorkers(t, m, 0, 15*time.Second)
	if err := worker.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	waitForWorkers(t, m, 1, 10*time.Second)

	id := submit(t, m, receiver)
	if got := waitForTerminal(t, m, id, 20*time.Second); got.Status != "completed" {
		t.Errorf("job %s ended %q, want \"completed\"", id, got.Status)
	}
}

// TestClusterRestart kills a whole cluster and restarts it with the same
// settings, the joined node first: its join address is down, but it is already
// a member, so it must come up and wait for the other one.
func TestClusterRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 2-master cluster twice")
	}

	bin := buildBinaries(t)
	runDir := newRunDir(t, newReceiver(t))
	first := startMaster(t, bin, runDir, 1, "", nil)
	waitForLeader(t, []*master{first}, 15*time.Second)
	second := startMaster(t, bin, runDir, 2, first.grpcAddr, nil)
	masters := []*master{first, second}
	waitForJoined(t, masters, 15*time.Second)

	stop(t, first.cmd)
	stop(t, second.cmd)
	for _, m := range []*master{second, first} {
		m.cmd = start(t, m.cmd.Path, filepath.Join(runDir, m.nodeID+"-restarted.log"), m.cmd.Env)
	}

	waitForLeader(t, masters, 15*time.Second)
	waitForJoined(t, masters, 15*time.Second)
}

func buildBinaries(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"master", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), "./cmd/"+name)
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, out)
		}
	}
	return dir
}

// startMaster starts a master on localhost; extraEnv overrides its settings.
func startMaster(t *testing.T, bin, runDir string, n int, joinAddr string, certs *testCerts, extraEnv ...string) *master {
	t.Helper()
	m := &master{
		nodeID:   fmt.Sprintf("master-%d", n),
		grpcAddr: fmt.Sprintf("localhost:%d", freePort(t)),
		raftAddr: fmt.Sprintf("localhost:%d", freePort(t)),
		certs:    certs,
	}
	_, grpcPort, _ := net.SplitHostPort(m.grpcAddr)
	env := []string{
		"NODE_ID=" + m.nodeID,
		"BIND_ADDR=" + m.raftAddr,
		"GRPC_MASTER_PORT=" + grpcPort,
		fmt.Sprintf("HTTP_PORT=%d", freePort(t)),
		fmt.Sprintf("METRICS_PORT=%d", freePort(t)),
		"RAFT_DIR=" + t.TempDir(),
		fmt.Sprintf("BOOTSTRAP=%t", joinAddr == ""),
		"JOIN_ADDR=" + joinAddr,
	}
	m.cmd = start(t, filepath.Join(bin, "master"), filepath.Join(runDir, m.nodeID+".log"), slices.Concat(env, certs.env(), extraEnv))
	return m
}

// startWorker starts a worker whose gRPC server listens on grpcPort; extraEnv
// overrides its settings.
func startWorker(t *testing.T, bin, runDir, id, masterAddrs string, grpcPort int, certs *testCerts, extraEnv ...string) *exec.Cmd {
	t.Helper()
	env := []string{
		"WORKER_ID=" + id,
		"MASTER_ADDRS=" + masterAddrs,
		fmt.Sprintf("GRPC_WORKER_PORT=%d", grpcPort),
		fmt.Sprintf("WORKER_HTTP_PORT=%d", freePort(t)),
		"WEBHOOK_SECRET=" + webhookSecret,
	}
	return start(t, filepath.Join(bin, "worker"), filepath.Join(runDir, id+".log"), slices.Concat(env, certs.env(), extraEnv))
}

// start runs a node in the run directory that holds logPath.
func start(t *testing.T, path, logPath string, env []string) *exec.Cmd {
	t.Helper()
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(path)
	cmd.Dir = filepath.Dir(logPath)
	cmd.Env = append(os.Environ(),
		"CONDUCTOR_PROFILE=development",
		"JWT_SECRET_KEY=failover-test-secret",
	)
	cmd.Env = append(cmd.Env, env...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
		logFile.Close()
	})
	return cmd
}

// stop sends SIGKILL, the way a crashed machine leaves the cluster: no
// graceful leadership transfer.
func stop(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
}

// handedOut holds every port freePort has returned. The port is closed before
// the process that will use it starts, so the kernel can return it again; a
// second node given the same port fails to bind, or receives another node's
// traffic.
var (
	handedOutMu sync.Mutex
	handedOut   = map[int]bool{}
)

func freePort(t *testing.T) int {
	t.Helper()
	handedOutMu.Lock()
	defer handedOutMu.Unlock()
	for {
		l, err := net.Listen("tcp", "localhost:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		if !handedOut[port] {
			handedOut[port] = true
			return port
		}
	}
}

func health(m *master) (*proto.GetClusterHealthResponse, error) {
	creds := insecure.NewCredentials()
	if m.certs != nil {
		creds = m.certs.clientCreds(true)
	}
	return healthWith(m, creds)
}

func dial(m *master, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	return grpc.NewClient(m.grpcAddr, grpc.WithTransportCredentials(creds), grpc.WithDisableServiceConfig())
}

func healthWith(m *master, creds credentials.TransportCredentials) (*proto.GetClusterHealthResponse, error) {
	conn, err := dial(m, creds)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return proto.NewMasterServiceClient(conn).GetClusterHealth(ctx, &proto.GetClusterHealthRequest{})
}

func waitForLeader(t *testing.T, candidates []*master, timeout time.Duration) *master {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, m := range candidates {
			if h, err := health(m); err == nil && h.IsLeader {
				return m
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("no leader among %d masters after %v", len(candidates), timeout)
	return nil
}

// waitForJoined waits until every master follows or is the leader, which a
// node only does once it has joined the cluster.
func waitForJoined(t *testing.T, masters []*master, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		joined := 0
		for _, m := range masters {
			if h, err := health(m); err == nil && h.LeaderAddress != "" {
				joined++
			}
		}
		if joined == len(masters) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("not all %d masters joined after %v", len(masters), timeout)
}

// newRunDir returns the directory the nodes run in. It holds their config, which
// allows webhooks to r only, and their logs. It is deleted when the test passes
// and kept, with its path printed, when it fails.
func newRunDir(t *testing.T, r *receiver) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "conductor-failover-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "config"), 0o700); err != nil {
		t.Fatal(err)
	}
	config := fmt.Sprintf(`worker:
  advertise_host: localhost
webhook:
  receivers:
    - host: %s
      secret_env: WEBHOOK_SECRET
`, r.Listener.Addr())
	if err := os.WriteFile(filepath.Join(dir, "config", "dev.yaml"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("process logs kept in %s", dir)
			return
		}
		_ = os.RemoveAll(dir)
	})
	return dir
}

func waitForWorkers(t *testing.T, m *master, want int32, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if h, err := health(m); err == nil && h.WorkerCount == want {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("%s did not see %d workers after %v", m.nodeID, want, timeout)
}

// waitForStopping waits until the leader has heard that a worker is stopping,
// which the worker announces by reporting every slot as taken.
func waitForStopping(t *testing.T, leader *master, workerID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, w := range listWorkers(t, leader) {
			if w.Id == workerID && w.ActiveJobs == w.MaxConcurrentJobs {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s did not hear that %s is stopping after %v", leader.nodeID, workerID, timeout)
}

// submit sends a webhook for r to m and returns the job's ID.
func submit(t *testing.T, m *master, r *receiver) string {
	t.Helper()
	return submitTo(t, m, r.URL+"/hook")
}

func submitTo(t *testing.T, m *master, url string) string {
	t.Helper()
	c, err := client.New(m.grpcAddr, m.certs.clientOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id, err := c.SubmitJob(ctx, url, []byte(webhookBody), 5, 3)
	if err != nil {
		t.Fatalf("submit via %s: %v", m.nodeID, err)
	}
	return id
}

// assignedTo returns the ID of the worker that has the job.
func assignedTo(t *testing.T, m *master, jobID string) string {
	t.Helper()
	c, err := client.New(m.grpcAddr, m.certs.clientOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	j, err := c.GetJobStatus(ctx, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return j.AssignedTo
}

func waitForTerminal(t *testing.T, m *master, jobID string, timeout time.Duration) *proto.Job {
	t.Helper()
	c, err := client.New(m.grpcAddr, m.certs.clientOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	j, err := c.WaitForJobCompletion(ctx, jobID, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("job %s: %v", jobID, err)
	}
	return j
}
