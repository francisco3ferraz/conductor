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

// panickingPolicy leaves a new job alone for a moment, so that the leader
// answers its submission before crashing.
const panickingPolicy = `package scheduler

import (
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
)

type panicking struct{}

func (panicking) name() string { return "panicking" }

func (panicking) selectWorker(j *job.Job, _ []*candidate) *candidate {
	if time.Since(j.CreatedAt) < 500*time.Millisecond {
		return nil
	}
	panic("bad job")
}
`

// buildPanickingMaster builds a master that schedules with panickingPolicy.
// go build's -overlay adds the policy to this one binary, so the real scheduler
// needs no hook for it.
func buildPanickingMaster(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	scheduler, err := filepath.Abs(filepath.Join(repoRoot, "internal", "scheduler"))
	if err != nil {
		t.Fatal(err)
	}
	policies, err := os.ReadFile(filepath.Join(scheduler, "policy.go"))
	if err != nil {
		t.Fatal(err)
	}
	const signature = "func newPolicy(name string) policy {\n"
	if !strings.Contains(string(policies), signature) {
		t.Fatalf("policy.go does not contain %q", signature)
	}

	replace := map[string]string{}
	for name, content := range map[string]string{
		"policy.go":    strings.Replace(string(policies), signature, signature+"\treturn panicking{}\n", 1),
		"panicking.go": panickingPolicy,
	} {
		replace[filepath.Join(scheduler, name)] = filepath.Join(dir, name)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	overlay, err := json.Marshal(map[string]any{"Replace": replace})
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
