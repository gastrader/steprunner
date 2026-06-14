package engine

import "fmt"

// WaitingError is returned by a handler to signal that its step cannot proceed
// yet because an external condition (e.g. human approval) is not met. The step
// is recorded as `waiting` and the pipeline pauses without failing; a later
// re-run re-checks the condition. This is the human-in-the-loop case.
type WaitingError struct{ Reason string }

func (e *WaitingError) Error() string { return e.Reason }

// Waiting builds a WaitingError with a human-readable reason.
func Waiting(reason string) error { return &WaitingError{Reason: reason} }

// PausedError is returned by Pipeline.Run when no step failed but one or more
// steps are waiting on an external signal. It is a normal (non-failure) outcome:
// the run is incomplete but resumable, not broken.
type PausedError struct{ Waiting []StepRecord }

func (e *PausedError) Error() string {
	return fmt.Sprintf("paused: %d step(s) waiting on an external signal", len(e.Waiting))
}
