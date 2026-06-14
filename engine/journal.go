package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Status is the lifecycle state of a single step in the journal.
type Status string

const (
	StatusPending     Status = "pending"
	StatusRunning     Status = "running"     // in flight; if seen on load, the process crashed mid-step
	StatusInterrupted Status = "interrupted" // cancelled cooperatively (Ctrl-C)
	StatusWaiting     Status = "waiting"     // paused on an external signal (human-in-the-loop)
	StatusSucceeded   Status = "succeeded"
	StatusFailed      Status = "failed" // exhausted retries with an error
)

// StepRecord is the persisted result of one step. Only StatusSucceeded steps are
// skipped on resume; anything else re-runs.
type StepRecord struct {
	Name       string           `json:"name"`
	Status     Status           `json:"status"`
	Output     string           `json:"output,omitempty"`
	Error      string           `json:"error,omitempty"`
	InputHash  string           `json:"input_hash,omitempty"`  // hash of the inputs that produced a succeeded Output
	WaitingFor string           `json:"waiting_for,omitempty"` // reason a waiting step is paused
	Attempts   int              `json:"attempts,omitempty"`
	Failures   []AttemptFailure `json:"failures,omitempty"` // one entry per failed attempt this pass
	StartedAt  time.Time        `json:"started_at,omitempty"`
	FinishedAt time.Time        `json:"finished_at,omitempty"`
}

// AttemptFailure records a single failed attempt of a step.
type AttemptFailure struct {
	Attempt int       `json:"attempt"`
	Error   string    `json:"error"`
	At      time.Time `json:"at"`
}

// Journal is the on-disk record of a pipeline run. It is persisted after every
// status change so a crash or kill can be resumed from the last durable point.
// All access is guarded by mu so concurrent steps (Phase 4) can update it safely.
type Journal struct {
	Steps map[string]*StepRecord `json:"steps"`
	Order []string               `json:"order"`

	path string
	mu   sync.Mutex
}

// LoadJournal reads the journal at path. A missing file is not an error — it
// yields an empty journal representing a fresh run.
func LoadJournal(path string) (*Journal, error) {
	j := &Journal{
		Steps: make(map[string]*StepRecord),
		path:  path,
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return j, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, j); err != nil {
		return nil, fmt.Errorf("parse journal %s: %w", path, err)
	}
	if j.Steps == nil {
		j.Steps = make(map[string]*StepRecord)
	}
	j.path = path
	return j, nil
}

// commit looks up (or creates) the record for name, applies mutate, and persists
// the journal atomically — all under the lock. Routing every mutation through
// commit is what keeps concurrent step updates from racing a marshal.
func (j *Journal) commit(name string, mutate func(rec *StepRecord)) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	mutate(j.recordLocked(name))
	return j.saveLocked()
}

func (j *Journal) recordLocked(name string) *StepRecord {
	rec := j.Steps[name]
	if rec == nil {
		rec = &StepRecord{Name: name, Status: StatusPending}
		j.Steps[name] = rec
		j.Order = append(j.Order, name)
	}
	return rec
}

// snapshot returns a copy of the record for name (and whether it existed), for
// reading without holding the lock.
func (j *Journal) snapshot(name string) (StepRecord, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if rec, ok := j.Steps[name]; ok {
		return *rec, true
	}
	return StepRecord{}, false
}

// waiting returns copies of all records currently paused on an external signal,
// in pipeline order.
func (j *Journal) waiting() []StepRecord {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []StepRecord
	for _, name := range j.Order {
		if r := j.Steps[name]; r != nil && r.Status == StatusWaiting {
			out = append(out, *r)
		}
	}
	return out
}

// output returns the recorded output of a (completed) step.
func (j *Journal) output(name string) string {
	j.mu.Lock()
	defer j.mu.Unlock()
	if rec, ok := j.Steps[name]; ok {
		return rec.Output
	}
	return ""
}

// saveLocked writes the journal atomically: write to a temp file in the same
// directory, fsync, then rename over the target. A crash mid-write leaves the
// previous journal intact rather than a truncated/corrupt file. Callers must
// hold mu.
func (j *Journal) saveLocked() error {
	data, err := json.MarshalIndent(j, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(j.path)
	tmp, err := os.CreateTemp(dir, ".dr-journal-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op once the rename succeeds

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, j.path)
}
