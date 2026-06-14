package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

func init() {
	Register("sleep", sleepHandler)
	Register("echo", echoHandler)
	Register("flaky", flakyHandler)
	Register("gate", gateHandler)
}

// gateHandler is a human-in-the-loop gate. It proceeds once the file named by
// `signal` exists; until then it (optionally) writes a `marker` file explaining
// what to do, and reports the step as waiting so the pipeline pauses.
func gateHandler(ctx context.Context, in StepInput) (string, error) {
	signal := in.Params["signal"]
	if signal == "" {
		return "", fmt.Errorf("gate: missing 'signal' param (path to the file that opens the gate)")
	}

	switch _, err := os.Stat(signal); {
	case err == nil:
		return "signal present: " + signal, nil
	case !errors.Is(err, os.ErrNotExist):
		return "", err // unexpected stat error (permissions, etc.)
	}

	reason := in.Params["message"]
	if reason == "" {
		reason = "external approval required"
	}
	if marker := in.Params["marker"]; marker != "" {
		body := fmt.Sprintf("%s\n\nTo proceed, create the signal file:\n  %s\n", reason, signal)
		_ = os.WriteFile(marker, []byte(body), 0o644)
	}
	return "", Waiting(fmt.Sprintf("%s (create %s to proceed)", reason, signal))
}

// flakyHandler fails on attempts 1..failUntil, then succeeds. It makes retry and
// backoff behavior deterministic to demonstrate and test.
func flakyHandler(ctx context.Context, in StepInput) (string, error) {
	failUntil := 0
	if v := in.Params["failUntil"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			failUntil = n
		}
	}
	if in.Attempt <= failUntil {
		return "", fmt.Errorf("transient failure on attempt %d", in.Attempt)
	}
	return fmt.Sprintf("succeeded on attempt %d", in.Attempt), nil
}

// sleepHandler sleeps for `seconds` (default 1), honoring cancellation, then
// returns `message` (or a default). It gives the demo a window to kill the
// process mid-step.
func sleepHandler(ctx context.Context, in StepInput) (string, error) {
	secs := 1
	if v := in.Params["seconds"]; v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			secs = n
		}
	}
	if err := sleepCtx(ctx, time.Duration(secs)*time.Second); err != nil {
		return "", err
	}
	if msg := in.Params["message"]; msg != "" {
		return msg, nil
	}
	return fmt.Sprintf("slept %ds", secs), nil
}

// echoHandler returns its `message` param unchanged.
func echoHandler(ctx context.Context, in StepInput) (string, error) {
	return in.Params["message"], nil
}

// sleepCtx sleeps for d but returns early if ctx is cancelled.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
