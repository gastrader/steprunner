package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/gastrader/steprunner/engine"
)

const (
	defaultJournalPath  = "dr-journal.json"
	defaultPipelinePath = "pipeline.yaml"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		runCmd(os.Args[2:])
	case "status":
		statusCmd(os.Args[2:])
	case "reset":
		resetCmd(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `dr - durable step runner

usage:
  dr run     [--pipeline file] [--journal file]   run the pipeline, resuming from the journal
  dr status  [--pipeline file] [--journal file]   print each step's state
  dr reset   [--journal file]                     delete the journal (start fresh)
`)
}

func runCmd(args []string) {
	journalPath, pipelinePath := commonFlags("run", args)

	// Cancel the run context on Ctrl-C so the in-flight step returns promptly;
	// the journal is already persisted as "running", so we resume there.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pipeline := loadPipeline(pipelinePath)
	j, err := engine.LoadJournal(journalPath)
	if err != nil {
		fatal(err)
	}

	var paused *engine.PausedError
	switch err := pipeline.Run(ctx, j); {
	case err == nil:
		fmt.Println("\nall steps complete.")
	case errors.As(err, &paused):
		fmt.Println("\npaused - waiting on external signal(s):")
		for _, w := range paused.Waiting {
			fmt.Printf("  - %-16s %s\n", w.Name, w.WaitingFor)
		}
		fmt.Println("re-run `dr run` once the condition is met.")
	default:
		fmt.Fprintf(os.Stderr, "\nrun stopped: %v\n", err)
		os.Exit(1)
	}
}

func statusCmd(args []string) {
	journalPath, pipelinePath := commonFlags("status", args)
	spec, err := engine.LoadPipelineSpec(pipelinePath)
	if err != nil {
		fatal(err)
	}
	j, err := engine.LoadJournal(journalPath)
	if err != nil {
		fatal(err)
	}

	name := spec.Name
	if name == "" {
		name = "(unnamed)"
	}
	fmt.Printf("pipeline: %s  (%s, %d steps)\n", pipelinePath, name, len(spec.Steps))
	fmt.Printf("journal:  %s\n\n", journalPath)

	counts := map[engine.Status]int{}
	willRun := 0
	for _, step := range spec.Steps {
		rec := j.Steps[step.Name]
		status := engine.StatusPending
		if rec != nil {
			status = rec.Status
		}
		counts[status]++
		if willRerun(step, rec, j) {
			willRun++
		}
		fmt.Printf("  %-16s %-12s %s\n", step.Name, status, statusDetail(step, rec, j))
	}

	fmt.Printf("\n  summary: %s\n", summary(counts))
	if willRun > 0 {
		fmt.Printf("  %d step(s) will run on next `dr run`\n", willRun)
	} else {
		fmt.Printf("  up to date - nothing to run\n")
	}
}

// willRerun reports whether a step would execute on the next run: it isn't
// succeeded, or its inputs (own config + recorded upstream outputs) have changed.
func willRerun(step engine.StepSpec, rec *engine.StepRecord, j *engine.Journal) bool {
	if rec == nil || rec.Status != engine.StatusSucceeded {
		return true
	}
	return rec.InputHash != step.InputHash(upstreamOutputs(j, step.DependsOn))
}

// statusDetail builds the trailing description for a step: timing or
// failure/retry info, a "will re-run" flag, and its dependencies.
func statusDetail(step engine.StepSpec, rec *engine.StepRecord, j *engine.Journal) string {
	var parts []string
	if rec != nil {
		switch rec.Status {
		case engine.StatusSucceeded:
			if d := durationOf(rec); d != "" {
				parts = append(parts, d)
			}
			if willRerun(step, rec, j) {
				parts = append(parts, "inputs changed - will re-run")
			}
		case engine.StatusFailed:
			parts = append(parts, fmt.Sprintf("%d attempt(s)", rec.Attempts))
			if rec.Error != "" {
				parts = append(parts, "last error: "+rec.Error)
			}
		case engine.StatusWaiting:
			parts = append(parts, "waiting: "+rec.WaitingFor)
		case engine.StatusRunning:
			parts = append(parts, "in progress or crashed - will re-run")
		case engine.StatusInterrupted:
			parts = append(parts, "interrupted - will re-run")
		}
	}
	if len(step.DependsOn) > 0 {
		parts = append(parts, "depends on "+strings.Join(step.DependsOn, ", "))
	}
	return strings.Join(parts, "  |  ")
}

// durationOf returns a rounded wall-clock duration for a completed step, or "".
func durationOf(rec *engine.StepRecord) string {
	if rec.StartedAt.IsZero() || rec.FinishedAt.IsZero() || rec.FinishedAt.Before(rec.StartedAt) {
		return ""
	}
	return rec.FinishedAt.Sub(rec.StartedAt).Round(10 * time.Millisecond).String()
}

// summary renders status counts in a stable order, omitting zeros.
func summary(counts map[engine.Status]int) string {
	var parts []string
	for _, s := range []engine.Status{
		engine.StatusSucceeded, engine.StatusFailed, engine.StatusWaiting,
		engine.StatusRunning, engine.StatusInterrupted, engine.StatusPending,
	} {
		if counts[s] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", counts[s], s))
		}
	}
	if len(parts) == 0 {
		return "no steps"
	}
	return strings.Join(parts, ", ")
}

// upstreamOutputs collects the recorded outputs of the given dependency steps.
func upstreamOutputs(j *engine.Journal, deps []string) map[string]string {
	if len(deps) == 0 {
		return nil
	}
	out := make(map[string]string, len(deps))
	for _, dep := range deps {
		if rec := j.Steps[dep]; rec != nil {
			out[dep] = rec.Output
		}
	}
	return out
}

func resetCmd(args []string) {
	journalPath, _ := commonFlags("reset", args)
	if err := os.Remove(journalPath); err != nil && !os.IsNotExist(err) {
		fatal(err)
	}
	fmt.Printf("removed %s\n", journalPath)
}

// loadPipeline loads and compiles the pipeline config, exiting on error.
func loadPipeline(path string) *engine.Pipeline {
	spec, err := engine.LoadPipelineSpec(path)
	if err != nil {
		fatal(err)
	}
	pipeline, err := spec.Compile()
	if err != nil {
		fatal(err)
	}
	return pipeline
}

// commonFlags parses the shared --journal and --pipeline flags for a subcommand.
func commonFlags(name string, args []string) (journalPath, pipelinePath string) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	j := fs.String("journal", defaultJournalPath, "path to journal file")
	p := fs.String("pipeline", defaultPipelinePath, "path to pipeline config (YAML)")
	fs.Parse(args)
	return *j, *p
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
