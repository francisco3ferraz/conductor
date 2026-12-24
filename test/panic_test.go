package test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/client"
)

// TestSchedulerPanicFailover submits a webhook that makes the scheduler of every
// master panic. Only the leader may die of it: the webhook must end up in the
// dead-letter queue, and the survivors must keep running and delivering others.
func TestSchedulerPanicFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-master cluster")
	}

	receiver := newReceiver(t)
	badURL := receiver.URL + "/bad"
	bin := buildBinaries(t)
	buildPanickingMaster(t, bin, badURL)
	leader, followers := startCluster(t, bin, newRunDir(t, receiver))

	bad := submitTo(t, leader, badURL)
	giveUp := time.AfterFunc(10*time.Second, func() { _ = leader.cmd.Process.Kill() })
	defer giveUp.Stop()
	_ = leader.cmd.Wait()
	if got := leader.cmd.ProcessState.String(); got != "exit status 2" {
		t.Fatalf("the leader ended with %q, want \"exit status 2\", which a panic gives", got)
	}

	newLeader := requireFailover(t, followers, receiver)

	c, err := client.New(newLeader.grpcAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	jobs, total, err := c.ListDLQ(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || total != 1 {
		t.Fatalf("dead-letter queue lists %d of %d jobs, want 1 of 1", len(jobs), total)
	}
	const wantError = "the scheduler panicked: bad job"
	if j := jobs[0]; j.Id != bad || j.ErrorMessage != wantError {
		t.Errorf("dead-letter queue has job %s with error %q, want %s with %q", j.Id, j.ErrorMessage, bad, wantError)
	}
	if got := receiver.timesReceived(bad); got != 0 {
		t.Errorf("webhook %s arrived %d times, want 0", bad, got)
	}
	for _, m := range followers {
		if _, err := health(m); err != nil {
			t.Errorf("%s no longer runs: %v", m.nodeID, err)
		}
	}
}

// panicOnBadJob goes after handleJob, with the URL of the bad job. It leaves the
// job alone for a moment, so that the leader answers its submission before
// crashing, and panics with a lock held, as a real bug could.
const (
	handleJob     = "defer s.setAsideOnPanic(j.ID)\n"
	panicOnBadJob = `if j.URL == %q {
	if time.Since(j.CreatedAt) < 500*time.Millisecond {
		return true
	}
	s.loadsMu.Lock()
	panic("bad job")
}
`
)

// buildPanickingMaster replaces the master in bin by one whose scheduler panics
// on a job for badURL. go build's -overlay changes scheduler.go for this one
// binary, so the real scheduler needs no hook for it.
func buildPanickingMaster(t *testing.T, bin, badURL string) {
	t.Helper()
	dir := t.TempDir()
	original, err := filepath.Abs(filepath.Join(repoRoot, "internal", "scheduler", "scheduler.go"))
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(source), handleJob) {
		t.Fatalf("scheduler.go does not contain %q", handleJob)
	}
	changed := filepath.Join(dir, "scheduler.go")
	if err := os.WriteFile(changed, []byte(strings.Replace(string(source), handleJob, handleJob+fmt.Sprintf(panicOnBadJob, badURL), 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	overlay, err := json.Marshal(map[string]any{"Replace": map[string]string{original: changed}})
	if err != nil {
		t.Fatal(err)
	}
	overlayFile := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(overlayFile, overlay, 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("go", "build", "-overlay", overlayFile, "-o", filepath.Join(bin, "master"), "./cmd/master")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build panicking master: %v\n%s", err, out)
	}
}
