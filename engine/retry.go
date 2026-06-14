package engine

import (
	"fmt"
	"math"
	"time"
)

// RetryPolicy is the resolved (defaults applied, durations parsed) retry config
// for a step.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	Multiplier  float64
}

// backoff returns the delay to wait after `attempt` failures (1-based): the
// first failure waits BaseDelay, each subsequent failure multiplies by
// Multiplier, capped at MaxDelay.
func (p RetryPolicy) backoff(attempt int) time.Duration {
	d := float64(p.BaseDelay) * math.Pow(p.Multiplier, float64(attempt-1))
	if math.IsInf(d, 1) || d > float64(p.MaxDelay) {
		return p.MaxDelay
	}
	return time.Duration(d)
}

// resolve turns the optional config block into a concrete policy. A nil block
// means no retries (1 attempt); a present-but-sparse block defaults to 3
// attempts with 200ms→10s exponential backoff.
func (rs *RetrySpec) resolve() (RetryPolicy, error) {
	p := RetryPolicy{
		MaxAttempts: 1,
		BaseDelay:   200 * time.Millisecond,
		MaxDelay:    10 * time.Second,
		Multiplier:  2.0,
	}
	if rs == nil {
		return p, nil
	}

	p.MaxAttempts = 3 // a retry block implies the caller wants retries
	if rs.MaxAttempts > 0 {
		p.MaxAttempts = rs.MaxAttempts
	}
	if rs.Multiplier > 0 {
		p.Multiplier = rs.Multiplier
	}
	if rs.BaseDelay != "" {
		d, err := time.ParseDuration(rs.BaseDelay)
		if err != nil {
			return p, fmt.Errorf("baseDelay %q: %w", rs.BaseDelay, err)
		}
		p.BaseDelay = d
	}
	if rs.MaxDelay != "" {
		d, err := time.ParseDuration(rs.MaxDelay)
		if err != nil {
			return p, fmt.Errorf("maxDelay %q: %w", rs.MaxDelay, err)
		}
		p.MaxDelay = d
	}
	return p, nil
}
