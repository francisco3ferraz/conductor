package test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSchedulerPanicFailover is TestLeaderFailover with a leader that ends by
// itself, because its scheduler panics on the submitted job.
func TestSchedulerPanicFailover(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-master cluster")
	}

	testLeaderFailover(t, buildBinaries(t), buildPanickingMaster(t), func(t *testing.T, leader *exec.Cmd) {
		t.Helper()
		giveUp := time.AfterFunc(10*time.Second, func() { _ = leader.Process.Kill() })
		defer giveUp.Stop()
		_ = leader.Wait()
		if got := leader.ProcessState.String(); got != "exit status 2" {
			t.Fatalf("the leader ended with %q, want \"exit status 2\", which a panic gives", got)
		}
	})
}

// panicOnJob goes after eachJob in the scheduling pass. It leaves a new job alone
// for a moment, so that the leader answers its submission before crashing.
const (
	eachJob    = "for _, j := range due {\n"
	panicOnJob = `if time.Since(j.CreatedAt) < 500*time.Millisecond {
	break
}
panic("bad job")
`
)

// buildPanickingMaster builds a master whose scheduler panics on every job. go
// build's -overlay changes scheduler.go for this one binary, so the real
// scheduler needs no hook for it.
func buildPanickingMaster(t *testing.T) string {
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
	if !strings.Contains(string(source), eachJob) {
		t.Fatalf("scheduler.go does not contain %q", eachJob)
	}
	changed := filepath.Join(dir, "scheduler.go")
	if err := os.WriteFile(changed, []byte(strings.Replace(string(source), eachJob, eachJob+panicOnJob, 1)), 0o600); err != nil {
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

	cmd := exec.Command("go", "build", "-overlay", overlayFile, "-o", filepath.Join(dir, "master"), "./cmd/master")
	cmd.Dir = repoRoot
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build panicking master: %v\n%s", err, out)
	}
	return dir
}
