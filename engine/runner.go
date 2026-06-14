package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// logMu serializes log lines so output from concurrently-running steps doesn't
// interleave mid-line.
var logMu sync.Mutex

func logf(format string, args ...any) {
	logMu.Lock()
	defer logMu.Unlock()
	fmt.Printf(format+"\n", args...)
}

// Run executes the pipeline as a DAG: each step waits for its dependencies to
// finish, then runs; independent steps run concurrently. The journal is
// persisted after every status change, so a re-run resumes after a crash, picks
// up config changes, and (because upstream outputs are part of each step's input
// hash) re-runs the downstream of anything whose output changed.
//
// Outcomes:
//   - failure/interrupt — the group context is cancelled (fail-fast); in-flight
//     steps record themselves interrupted and Run returns the error.
//   - waiting — a step paused on an external signal. Siblings still finish; steps
//     downstream of the waiting one are left un-run. Run returns *PausedError.
//   - success — every step succeeded; Run returns nil.
func (p *Pipeline) Run(ctx context.Context, j *Journal) error {
	if err := validateDAG(p.Steps); err != nil {
		return err
	}

	// One completion channel per step, closed when the step reaches any terminal
	// state this pass (succeeded, waiting, failed, interrupted) or is left blocked
	// by an un-succeeded dependency. Dependents wait on these.
	done := make(map[string]chan struct{}, len(p.Steps))
	for _, s := range p.Steps {
		done[s.Name] = make(chan struct{})
	}

	g, ctx := errgroup.WithContext(ctx)
	for _, s := range p.Steps {
		s := s
		g.Go(func() error {
			defer close(done[s.Name])

			// Wait for every dependency, or bail out on cancellation.
			for _, dep := range s.Spec.DependsOn {
				select {
				case <-done[dep]:
				case <-ctx.Done():
					return ctx.Err()
				}
			}

			// If any dependency did not succeed (it's waiting, failed, or itself
			// blocked), this step can't run. Leave it un-run so it executes once
			// the blockage clears; don't error, so siblings keep going.
			for _, dep := range s.Spec.DependsOn {
				if st, _ := j.snapshot(dep); st.Status != StatusSucceeded {
					return nil
				}
			}

			// Dependencies are succeeded now; gather their outputs.
			var upstream map[string]string
			if len(s.Spec.DependsOn) > 0 {
				upstream = make(map[string]string, len(s.Spec.DependsOn))
				for _, dep := range s.Spec.DependsOn {
					upstream[dep] = j.output(dep)
				}
			}
			return executeStep(ctx, j, s, upstream)
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}
	if waiters := j.waiting(); len(waiters) > 0 {
		return &PausedError{Waiting: waiters}
	}
	return nil
}

// executeStep runs a single step with its retry policy, persisting the journal
// around each attempt. It returns nil to continue (including when the step is
// skipped as cached, or paused as waiting), or an error to stop the pipeline
// (interrupt or exhausted-retry failure).
func executeStep(ctx context.Context, j *Journal, step Step, upstream map[string]string) error {
	hash := step.Spec.InputHash(upstream)

	prev, _ := j.snapshot(step.Name)
	why := runReason(prev, hash)
	if why == "" {
		logf("[skip] %-16s (cached: %s)", step.Name, prev.Output)
		return nil
	}

	attempts := step.Retry.MaxAttempts
	if attempts < 1 {
		attempts = 1
	}

	for attempt := 1; attempt <= attempts; attempt++ {
		// Persist "running" *before* the work so a kill mid-step leaves it
		// non-succeeded and it re-runs next time. Attempt 1 resets per-pass state.
		if err := j.commit(step.Name, func(r *StepRecord) {
			r.Status = StatusRunning
			r.Attempts = attempt
			r.FinishedAt = time.Time{}
			if attempt == 1 {
				r.StartedAt = time.Now()
				r.Failures = nil
				r.Output = ""
				r.Error = ""
				r.WaitingFor = ""
			}
		}); err != nil {
			return fmt.Errorf("save journal before %s: %w", step.Name, err)
		}

		label := why
		if attempt > 1 {
			label = fmt.Sprintf("retry %d/%d", attempt, attempts)
		}
		logf("[run]  %-16s (%s) ...", step.Name, label)

		out, err := step.Run(ctx, StepInput{Params: step.Spec.With, Attempt: attempt, Upstream: upstream})

		var waiting *WaitingError
		switch {
		case err == nil:
			// Completed successfully. Record the input hash that produced this
			// output; keep the result even if cancellation has since arrived,
			// but stop before starting the next step.
			if e := j.commit(step.Name, func(r *StepRecord) {
				r.Status = StatusSucceeded
				r.Output = out
				r.InputHash = hash
				r.Error = ""
				r.WaitingFor = ""
				r.FinishedAt = time.Now()
			}); e != nil {
				return fmt.Errorf("save journal after %s: %w", step.Name, e)
			}
			logf("[ok]   %-16s %s", step.Name, out)
			if ctx.Err() != nil {
				logf("[stop] interrupted after %s — resuming at the next step next run", step.Name)
				return ctx.Err()
			}
			return nil

		case errors.As(err, &waiting):
			// Paused on an external signal: not a failure and not retried. The
			// pipeline pauses; a re-run re-checks the condition.
			_ = j.commit(step.Name, func(r *StepRecord) {
				r.Status = StatusWaiting
				r.WaitingFor = waiting.Reason
				r.Error = ""
				r.FinishedAt = time.Now()
			})
			logf("[wait] %-16s %s", step.Name, waiting.Reason)
			return nil

		case ctx.Err() != nil:
			// Cancelled mid-step (Ctrl-C or a sibling's failure): interrupted,
			// not failed, so it re-runs next time.
			_ = j.commit(step.Name, func(r *StepRecord) {
				r.Status = StatusInterrupted
				r.FinishedAt = time.Now()
			})
			logf("[stop] %-16s interrupted — will resume here next run", step.Name)
			return ctx.Err()

		default:
			// A real failure. Record this attempt; give up only once exhausted.
			final := attempt == attempts
			_ = j.commit(step.Name, func(r *StepRecord) {
				r.Failures = append(r.Failures, AttemptFailure{Attempt: attempt, Error: err.Error(), At: time.Now()})
				r.Error = err.Error()
				r.FinishedAt = time.Now()
				if final {
					r.Status = StatusFailed
				}
			})
			if final {
				logf("[fail] %-16s failed after %d attempt(s): %v", step.Name, attempts, err)
				return fmt.Errorf("step %q failed after %d attempt(s): %w", step.Name, attempts, err)
			}

			delay := step.Retry.backoff(attempt)
			logf("[warn] %-16s attempt %d/%d failed: %v — retrying in %s", step.Name, attempt, attempts, err, delay)
			if e := sleepCtx(ctx, delay); e != nil {
				_ = j.commit(step.Name, func(r *StepRecord) { r.Status = StatusInterrupted })
				logf("[stop] %-16s interrupted during backoff — will resume next run", step.Name)
				return e
			}
		}
	}
	return nil // unreachable: the loop always returns on the final attempt
}

// runReason returns why a step must run, or "" if it can be skipped (cached).
// A succeeded step is skipped unless its effective inputs (own config + upstream
// outputs, captured in hash) changed; any other prior state always re-runs.
func runReason(prev StepRecord, hash string) string {
	switch prev.Status {
	case StatusSucceeded:
		if prev.InputHash != hash {
			return "inputs changed"
		}
		return "" // cached
	case StatusRunning:
		return "resuming after crash"
	case StatusInterrupted:
		return "resuming after interrupt"
	case StatusWaiting:
		return "re-checking external signal"
	case StatusFailed:
		return "retrying after failure"
	default: // pending / not yet recorded
		return "new"
	}
}
