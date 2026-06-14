package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func tempJournal(t *testing.T) *Journal {
	t.Helper()
	j, err := LoadJournal(filepath.Join(t.TempDir(), "journal.json"))
	if err != nil {
		t.Fatalf("LoadJournal: %v", err)
	}
	return j
}

// counter is a concurrency-safe per-step execution counter; steps now run in
// parallel, so test steps must not touch a bare map.
type counter struct {
	mu sync.Mutex
	n  map[string]int
}

func newCounter() *counter { return &counter{n: map[string]int{}} }

func (c *counter) inc(name string) {
	c.mu.Lock()
	c.n[name]++
	c.mu.Unlock()
}

func (c *counter) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[name]
}

func okStep(name string, c *counter) Step {
	return Step{Name: name, Spec: StepSpec{Name: name}, Run: func(ctx context.Context, in StepInput) (string, error) {
		c.inc(name)
		return name + "-out", nil
	}}
}

// A succeeded step is memoized: re-running the pipeline must not execute it
// again, and its status stays succeeded.
func TestResumeSkipsSucceeded(t *testing.T) {
	runs := newCounter()
	p := &Pipeline{Steps: []Step{okStep("a", runs), okStep("b", runs), okStep("c", runs)}}
	j := tempJournal(t)

	if err := p.Run(context.Background(), j); err != nil {
		t.Fatalf("first run: %v", err)
	}
	if err := p.Run(context.Background(), j); err != nil {
		t.Fatalf("second run: %v", err)
	}
	for _, n := range []string{"a", "b", "c"} {
		if runs.get(n) != 1 {
			t.Errorf("step %s executed %d times, want 1", n, runs.get(n))
		}
		if got := j.Steps[n].Status; got != StatusSucceeded {
			t.Errorf("step %s status = %s, want succeeded", n, got)
		}
	}
}

// Cancelling mid-step records `interrupted` (not failed); a subsequent run with
// a fresh context resumes at that step and completes.
func TestInterruptedThenResume(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	bRuns := 0

	a := Step{Name: "a", Spec: StepSpec{Name: "a"},
		Run: func(ctx context.Context, in StepInput) (string, error) { return "a", nil }}
	b := Step{Name: "b", Spec: StepSpec{Name: "b", DependsOn: []string{"a"}},
		Run: func(ctx context.Context, in StepInput) (string, error) {
			bRuns++
			if bRuns == 1 {
				cancel() // simulate Ctrl-C arriving mid-step
				<-ctx.Done()
				return "", ctx.Err()
			}
			return "b-done", nil
		}}
	c := Step{Name: "c", Spec: StepSpec{Name: "c", DependsOn: []string{"b"}},
		Run: func(ctx context.Context, in StepInput) (string, error) { return "c", nil }}
	p := &Pipeline{Steps: []Step{a, b, c}}
	j := tempJournal(t)

	err := p.Run(ctx, j)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("first run error = %v, want context.Canceled", err)
	}
	if got := j.Steps["a"].Status; got != StatusSucceeded {
		t.Errorf("a = %s, want succeeded", got)
	}
	if got := j.Steps["b"].Status; got != StatusInterrupted {
		t.Errorf("b = %s, want interrupted", got)
	}
	if rec := j.Steps["c"]; rec != nil && rec.Status != StatusPending {
		t.Errorf("c = %s, want untouched/pending", rec.Status)
	}

	if err := p.Run(context.Background(), j); err != nil {
		t.Fatalf("resume run: %v", err)
	}
	if got := j.Steps["b"].Status; got != StatusSucceeded {
		t.Errorf("b after resume = %s, want succeeded", got)
	}
	if got := j.Steps["c"].Status; got != StatusSucceeded {
		t.Errorf("c after resume = %s, want succeeded", got)
	}
	if bRuns != 2 {
		t.Errorf("b executed %d times, want 2 (interrupted once, then succeeded)", bRuns)
	}
}

// A step whose logic returns an error is recorded as `failed`, distinct from an
// interrupt, and the error is captured.
func TestFailedStatus(t *testing.T) {
	boom := errors.New("boom")
	a := Step{Name: "a", Run: func(ctx context.Context, in StepInput) (string, error) { return "", boom }}
	p := &Pipeline{Steps: []Step{a}}
	j := tempJournal(t)

	if err := p.Run(context.Background(), j); err == nil {
		t.Fatal("expected run to return an error")
	}
	if got := j.Steps["a"].Status; got != StatusFailed {
		t.Errorf("a = %s, want failed", got)
	}
	if j.Steps["a"].Error == "" {
		t.Error("expected the failure error to be recorded")
	}
}

func countingStep(name string, deps []string, with Params, c *counter) Step {
	return Step{
		Name: name,
		Spec: StepSpec{Name: name, Uses: "test", With: with, DependsOn: deps},
		Run: func(ctx context.Context, in StepInput) (string, error) {
			c.inc(name)
			// Output reflects the input param, so a changed input yields a
			// changed output that invalidates downstream (content-addressed).
			return name + "-" + in.Params["k"], nil
		},
	}
}

// fastRetry is a retry policy with negligible delays so retry tests run quickly.
func fastRetry(maxAttempts int) RetryPolicy {
	return RetryPolicy{MaxAttempts: maxAttempts, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, Multiplier: 2}
}

// A flaky step that fails its first two attempts retries and ultimately
// succeeds; each failed attempt is recorded in the journal.
func TestRetrySucceedsAfterFailures(t *testing.T) {
	runs := 0
	step := Step{
		Name:  "flaky",
		Spec:  StepSpec{Name: "flaky", Uses: "test"},
		Retry: fastRetry(3),
		Run: func(ctx context.Context, in StepInput) (string, error) {
			runs++
			if in.Attempt <= 2 {
				return "", fmt.Errorf("transient %d", in.Attempt)
			}
			return "recovered", nil
		},
	}
	j := tempJournal(t)
	if err := (&Pipeline{Steps: []Step{step}}).Run(context.Background(), j); err != nil {
		t.Fatalf("run: %v", err)
	}
	rec := j.Steps["flaky"]
	if rec.Status != StatusSucceeded {
		t.Errorf("status = %s, want succeeded", rec.Status)
	}
	if runs != 3 {
		t.Errorf("executed %d times, want 3", runs)
	}
	if rec.Attempts != 3 {
		t.Errorf("attempts = %d, want 3", rec.Attempts)
	}
	if len(rec.Failures) != 2 {
		t.Fatalf("recorded %d failures, want 2", len(rec.Failures))
	}
	if rec.Failures[0].Attempt != 1 || rec.Failures[1].Attempt != 2 {
		t.Errorf("failure attempt numbers = %d,%d, want 1,2", rec.Failures[0].Attempt, rec.Failures[1].Attempt)
	}
}

// A step that always errors is marked failed only after exhausting its attempts,
// with every attempt recorded.
func TestRetryExhaustsAndFails(t *testing.T) {
	runs := 0
	step := Step{
		Name:  "always",
		Spec:  StepSpec{Name: "always", Uses: "test"},
		Retry: fastRetry(3),
		Run: func(ctx context.Context, in StepInput) (string, error) {
			runs++
			return "", errors.New("nope")
		},
	}
	j := tempJournal(t)
	err := (&Pipeline{Steps: []Step{step}}).Run(context.Background(), j)
	if err == nil {
		t.Fatal("expected the run to fail after exhausting retries")
	}
	rec := j.Steps["always"]
	if rec.Status != StatusFailed {
		t.Errorf("status = %s, want failed", rec.Status)
	}
	if runs != 3 {
		t.Errorf("executed %d times, want 3", runs)
	}
	if len(rec.Failures) != 3 {
		t.Errorf("recorded %d failures, want 3", len(rec.Failures))
	}
}

func TestBackoffExponentialAndCapped(t *testing.T) {
	p := RetryPolicy{BaseDelay: 100 * time.Millisecond, MaxDelay: 500 * time.Millisecond, Multiplier: 2}
	want := []time.Duration{
		100 * time.Millisecond, // attempt 1: base
		200 * time.Millisecond, // attempt 2: base*2
		400 * time.Millisecond, // attempt 3: base*4
		500 * time.Millisecond, // attempt 4: base*8 -> capped at MaxDelay
	}
	for i, w := range want {
		if got := p.backoff(i + 1); got != w {
			t.Errorf("backoff(%d) = %s, want %s", i+1, got, w)
		}
	}
}

func TestRetrySpecResolve(t *testing.T) {
	var none *RetrySpec
	if p, _ := none.resolve(); p.MaxAttempts != 1 {
		t.Errorf("nil retry: MaxAttempts = %d, want 1 (no retries)", p.MaxAttempts)
	}
	p, err := (&RetrySpec{}).resolve()
	if err != nil {
		t.Fatalf("resolve empty block: %v", err)
	}
	if p.MaxAttempts != 3 {
		t.Errorf("empty retry block: MaxAttempts = %d, want 3", p.MaxAttempts)
	}
	if _, err := (&RetrySpec{BaseDelay: "nonsense"}).resolve(); err == nil {
		t.Error("expected an error for an unparseable baseDelay")
	}
}

// Changing one step's input re-runs that step and everything downstream of it,
// while unchanged steps and independent branches stay cached.
func TestInputChangeInvalidatesDownstream(t *testing.T) {
	runs := newCounter()
	// a -> b -> c is a dependency chain; d is independent.
	build := func(bValue string) *Pipeline {
		return &Pipeline{Steps: []Step{
			countingStep("a", nil, Params{"k": "1"}, runs),
			countingStep("b", []string{"a"}, Params{"k": bValue}, runs),
			countingStep("c", []string{"b"}, Params{"k": "1"}, runs),
			countingStep("d", nil, Params{"k": "1"}, runs),
		}}
	}
	j := tempJournal(t)

	if err := build("1").Run(context.Background(), j); err != nil {
		t.Fatalf("first run: %v", err)
	}
	// Change only b's input and re-run against the same journal.
	if err := build("2").Run(context.Background(), j); err != nil {
		t.Fatalf("second run: %v", err)
	}

	if runs.get("a") != 1 {
		t.Errorf("a ran %d times, want 1 (unchanged, cached)", runs.get("a"))
	}
	if runs.get("b") != 2 {
		t.Errorf("b ran %d times, want 2 (input changed)", runs.get("b"))
	}
	if runs.get("c") != 2 {
		t.Errorf("c ran %d times, want 2 (downstream of b, invalidated)", runs.get("c"))
	}
	if runs.get("d") != 1 {
		t.Errorf("d ran %d times, want 1 (independent of b, cached)", runs.get("d"))
	}
}

func TestInputHashStableAndSensitive(t *testing.T) {
	base := StepSpec{Uses: "sleep", With: Params{"a": "1", "b": "2"}}

	// Same content, different declaration order -> same hash.
	reordered := StepSpec{Uses: "sleep", With: Params{"b": "2", "a": "1"}}
	if base.InputHash(nil) != reordered.InputHash(nil) {
		t.Error("hash should be independent of param declaration order")
	}
	// Changed value -> different hash.
	if changed := (StepSpec{Uses: "sleep", With: Params{"a": "1", "b": "3"}}); base.InputHash(nil) == changed.InputHash(nil) {
		t.Error("hash should change when a param value changes")
	}
	// Changed handler -> different hash.
	if rehandled := (StepSpec{Uses: "echo", With: Params{"a": "1", "b": "2"}}); base.InputHash(nil) == rehandled.InputHash(nil) {
		t.Error("hash should change when the handler changes")
	}
	// Upstream outputs are part of the hash.
	if base.InputHash(map[string]string{"x": "1"}) == base.InputHash(map[string]string{"x": "2"}) {
		t.Error("hash should change when an upstream output changes")
	}
	if base.InputHash(nil) == base.InputHash(map[string]string{"x": "1"}) {
		t.Error("hash should change when an upstream is added")
	}
}

func TestCompileRejectsUnknownHandler(t *testing.T) {
	ps := &PipelineSpec{Steps: []StepSpec{{Name: "x", Uses: "does-not-exist"}}}
	if _, err := ps.Compile(); err == nil {
		t.Fatal("expected error for unknown handler")
	}
}

func TestCompileRejectsDuplicateName(t *testing.T) {
	ps := &PipelineSpec{Steps: []StepSpec{
		{Name: "x", Uses: "echo"},
		{Name: "x", Uses: "echo"},
	}}
	if _, err := ps.Compile(); err == nil {
		t.Fatal("expected error for duplicate step name")
	}
}
