package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A gate step pauses the pipeline until its signal file exists; the downstream
// step does not run. Once the signal appears, a re-run lets the gate succeed and
// the downstream proceed, while the upstream stays cached.
func TestGatePausesUntilSignal(t *testing.T) {
	signal := filepath.Join(t.TempDir(), "approved")

	buildRuns, deployRuns := 0, 0
	build := func() *Pipeline {
		b := Step{Name: "build", Spec: StepSpec{Name: "build"},
			Run: func(ctx context.Context, in StepInput) (string, error) { buildRuns++; return "built", nil }}
		gate := Step{Name: "approval", Spec: StepSpec{Name: "approval", DependsOn: []string{"build"},
			With: Params{"signal": signal, "message": "approve"}}, Run: gateHandler}
		deploy := Step{Name: "deploy", Spec: StepSpec{Name: "deploy", DependsOn: []string{"approval"}},
			Run: func(ctx context.Context, in StepInput) (string, error) { deployRuns++; return "deployed", nil }}
		return &Pipeline{Steps: []Step{b, gate, deploy}}
	}
	j := tempJournal(t)

	// First run: build succeeds, gate waits, deploy is blocked.
	err := build().Run(context.Background(), j)
	var paused *PausedError
	if !errors.As(err, &paused) {
		t.Fatalf("first run error = %v, want *PausedError", err)
	}
	if len(paused.Waiting) != 1 || paused.Waiting[0].Name != "approval" {
		t.Fatalf("paused waiting = %+v, want [approval]", paused.Waiting)
	}
	if got := j.Steps["build"].Status; got != StatusSucceeded {
		t.Errorf("build = %s, want succeeded", got)
	}
	if got := j.Steps["approval"].Status; got != StatusWaiting {
		t.Errorf("approval = %s, want waiting", got)
	}
	if rec := j.Steps["deploy"]; rec != nil && rec.Status == StatusSucceeded {
		t.Error("deploy should not have run before approval")
	}
	if deployRuns != 0 {
		t.Errorf("deploy ran %d times before approval, want 0", deployRuns)
	}

	// Approve, then re-run.
	if err := os.WriteFile(signal, []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := build().Run(context.Background(), j); err != nil {
		t.Fatalf("resume after approval: %v", err)
	}
	if got := j.Steps["approval"].Status; got != StatusSucceeded {
		t.Errorf("approval = %s, want succeeded", got)
	}
	if got := j.Steps["deploy"].Status; got != StatusSucceeded {
		t.Errorf("deploy = %s, want succeeded", got)
	}
	if buildRuns != 1 {
		t.Errorf("build ran %d times, want 1 (cached on resume)", buildRuns)
	}
	if deployRuns != 1 {
		t.Errorf("deploy ran %d times, want 1", deployRuns)
	}
}

// A waiting step must not cancel an independent sibling branch.
func TestWaitingDoesNotCancelSiblings(t *testing.T) {
	signal := filepath.Join(t.TempDir(), "never")
	siblingRan := false

	gate := Step{Name: "gate", Spec: StepSpec{Name: "gate", With: Params{"signal": signal}}, Run: gateHandler}
	sibling := Step{Name: "sibling", Spec: StepSpec{Name: "sibling"},
		Run: func(ctx context.Context, in StepInput) (string, error) { siblingRan = true; return "ok", nil }}

	j := tempJournal(t)
	err := (&Pipeline{Steps: []Step{gate, sibling}}).Run(context.Background(), j)

	var paused *PausedError
	if !errors.As(err, &paused) {
		t.Fatalf("run error = %v, want *PausedError", err)
	}
	if !siblingRan || j.Steps["sibling"].Status != StatusSucceeded {
		t.Errorf("independent sibling should have completed despite the gate waiting")
	}
}
