package test

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A node that ran on without its health checks would look down, or be judged by
// the answers of whatever program has the port.
func TestNodeStopsWhenItsPortIsTaken(t *testing.T) {
	if testing.Short() {
		t.Skip("starts 3 masters and a worker")
	}

	bin := buildBinaries(t)
	runDir := newRunDir(t, newReceiver(t))
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	taken := l.Addr().(*net.TCPAddr).Port

	running := startMaster(t, bin, runDir, 1, "", nil)
	waitForLeader(t, []*master{running}, 15*time.Second)

	for log, cmd := range map[string]*exec.Cmd{
		"master-2.log": startMaster(t, bin, runDir, 2, "", nil, fmt.Sprintf("HTTP_PORT=%d", taken)).cmd,
		"master-3.log": startMaster(t, bin, runDir, 3, "", nil, fmt.Sprintf("METRICS_PORT=%d", taken)).cmd,
		"worker-1.log": startWorker(t, bin, runDir, "worker-1", running.grpcAddr, freePort(t), nil, fmt.Sprintf("WORKER_HTTP_PORT=%d", taken)),
	} {
		giveUp := time.AfterFunc(15*time.Second, func() { _ = cmd.Process.Kill() })
		_ = cmd.Wait()
		giveUp.Stop()
		if got := cmd.ProcessState.String(); got != "exit status 1" {
			t.Errorf("%s: the node ended with %q, want \"exit status 1\"", log, got)
		}
		out, err := os.ReadFile(filepath.Join(runDir, log))
		if err != nil {
			t.Fatal(err)
		}
		if want := fmt.Sprintf("listen tcp :%d: bind: address already in use", taken); !strings.Contains(string(out), want) {
			t.Errorf("%s does not contain %q", log, want)
		}
	}
}
