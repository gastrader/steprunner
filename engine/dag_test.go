package engine

import (
	"context"
	"sync"
	"testing"
)

// A diamond DAG (a -> {b, c} -> d) must run b and c concurrently. The barrier
// below deadlocks the test (via the channel reads) if they were run serially,
// so passing proves real parallelism.
func TestDiamondRunsBranchesInParallel(t *testing.T) {
	var mu sync.Mutex
	running, maxRunning := 0, 0
	started := make(chan struct{}, 2)
	release := make(chan struct{})

	branch := func(name string) Step {
		return Step{
			Name: name,
			Spec: StepSpec{Name: name, DependsOn: []string{"a"}},
			Run: func(ctx context.Context, in StepInput) (string, error) {
				mu.Lock()
				running++
				if running > maxRunning {
					maxRunning = running
				}
				mu.Unlock()

				started <- struct{}{} // signal this branch has started
				<-release             // hold until the test releases both

				mu.Lock()
				running--
				mu.Unlock()
				return name + "-out", nil
			},
		}
	}

	a := Step{Name: "a", Spec: StepSpec{Name: "a"},
		Run: func(ctx context.Context, in StepInput) (string, error) { return "a-out", nil }}
	d := Step{Name: "d", Spec: StepSpec{Name: "d", DependsOn: []string{"b", "c"}},
		Run: func(ctx context.Context, in StepInput) (string, error) { return "d-out", nil }}

	p := &Pipeline{Steps: []Step{a, branch("b"), branch("c"), d}}
	j := tempJournal(t)

	errc := make(chan error, 1)
	go func() { errc <- p.Run(context.Background(), j) }()

	<-started // both branches must reach the barrier before either is released,
	<-started // which only happens if they run concurrently
	close(release)

	if err := <-errc; err != nil {
		t.Fatalf("run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if maxRunning < 2 {
		t.Errorf("max concurrent branches = %d, want >= 2", maxRunning)
	}
	if j.Steps["d"].Status != StatusSucceeded {
		t.Errorf("d = %s, want succeeded (ran after both branches)", j.Steps["d"].Status)
	}
}

// A downstream step receives its upstream steps' outputs.
func TestUpstreamOutputsPassedDownstream(t *testing.T) {
	up := Step{Name: "up", Spec: StepSpec{Name: "up"},
		Run: func(ctx context.Context, in StepInput) (string, error) { return "hello", nil }}

	var got string
	down := Step{Name: "down", Spec: StepSpec{Name: "down", DependsOn: []string{"up"}},
		Run: func(ctx context.Context, in StepInput) (string, error) {
			got = in.Upstream["up"]
			return in.Upstream["up"] + "-world", nil
		}}

	j := tempJournal(t)
	if err := (&Pipeline{Steps: []Step{up, down}}).Run(context.Background(), j); err != nil {
		t.Fatalf("run: %v", err)
	}
	if got != "hello" {
		t.Errorf("downstream saw upstream output %q, want %q", got, "hello")
	}
	if out := j.Steps["down"].Output; out != "hello-world" {
		t.Errorf("down output = %q, want %q", out, "hello-world")
	}
}

// Interrupting one branch of a diamond leaves the journal resumable: a re-run
// keeps the cached root, completes the branches, and runs the join.
func TestDiamondResumesAfterInterrupt(t *testing.T) {
	runs := newCounter()
	ctx, cancel := context.WithCancel(context.Background())

	build := func() *Pipeline {
		a := countingStep("a", nil, Params{"k": "1"}, runs)
		c := countingStep("c", []string{"a"}, Params{"k": "1"}, runs)
		d := countingStep("d", []string{"b", "c"}, Params{"k": "1"}, runs)
		// b interrupts the first pass once, then behaves normally.
		b := Step{Name: "b", Spec: StepSpec{Name: "b", DependsOn: []string{"a"}},
			Run: func(ctx context.Context, in StepInput) (string, error) {
				runs.inc("b")
				if runs.get("b") == 1 {
					cancel()
					<-ctx.Done()
					return "", ctx.Err()
				}
				return "b-out", nil
			}}
		return &Pipeline{Steps: []Step{a, b, c, d}}
	}

	j := tempJournal(t)
	if err := build().Run(ctx, j); err == nil {
		t.Fatal("first run should have been interrupted")
	}
	if j.Steps["a"].Status != StatusSucceeded {
		t.Errorf("a = %s, want succeeded before the interrupt", j.Steps["a"].Status)
	}

	if err := build().Run(context.Background(), j); err != nil {
		t.Fatalf("resume run: %v", err)
	}
	for _, n := range []string{"a", "b", "c", "d"} {
		if j.Steps[n].Status != StatusSucceeded {
			t.Errorf("%s = %s after resume, want succeeded", n, j.Steps[n].Status)
		}
	}
	if runs.get("a") != 1 {
		t.Errorf("a ran %d times, want 1 (cached on resume)", runs.get("a"))
	}
	if runs.get("d") != 1 {
		t.Errorf("d ran %d times, want 1 (only after both branches completed)", runs.get("d"))
	}
}

func TestValidateDAGRejectsCycle(t *testing.T) {
	steps := []Step{
		{Name: "a", Spec: StepSpec{Name: "a", DependsOn: []string{"b"}}},
		{Name: "b", Spec: StepSpec{Name: "b", DependsOn: []string{"a"}}},
	}
	if err := validateDAG(steps); err == nil {
		t.Fatal("expected a cycle error")
	}
}

func TestValidateDAGRejectsUnknownDependency(t *testing.T) {
	steps := []Step{
		{Name: "a", Spec: StepSpec{Name: "a", DependsOn: []string{"ghost"}}},
	}
	if err := validateDAG(steps); err == nil {
		t.Fatal("expected an unknown-dependency error")
	}
}
