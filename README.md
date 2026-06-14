# steprunner (`dr`)

A small **durable execution** engine: it runs a pipeline of steps, checkpointing
each step's completion and output to disk. If the process crashes or is killed
mid-run, re-running resumes from the last incomplete step instead of starting
over — the Workflow DevKit idea, stripped to its core.

A failure at step 8 of an investigation shouldn't throw away steps 1–7.

## What it does

- **Journal + resume** — each step's status and output are written to a JSON
  journal after every change; a re-run skips already-succeeded steps.
- **Content-addressed caching** — each step is hashed by its config *and its
  upstream outputs*. A step re-runs only when its effective inputs changed, and
  that invalidation flows downstream automatically.
- **Retries + backoff** — per-step retry policy with exponential backoff; every
  failed attempt is recorded.
- **DAG + parallelism** — steps declare `dependsOn`; independent steps run
  concurrently, upstream outputs are passed to downstream steps.
- **Human-in-the-loop gates** — a step can pause the run on an external signal
  (e.g. waiting for approval) and resume on a later re-run once the condition is
  met, without failing or blocking sibling branches.

## Layout

```
cmd/dr/      CLI (flags, run/status/reset, output)
engine/      importable durable-execution engine (journal, runner, DAG, retries…)
examples/    example pipelines
```

The `engine` package is the reusable core; `cmd/dr` is a thin CLI over it, and
other programs can import `github.com/gastrader/steprunner/engine` directly.

## Usage

```sh
go build -o dr.exe ./cmd/dr

dr run     [--pipeline file] [--journal file]   # run, resuming from the journal
dr status  [--pipeline file] [--journal file]   # print each step's state + DAG
dr reset   [--journal file]                      # delete the journal (start fresh)
```

Defaults: `--pipeline pipeline.yaml`, `--journal dr-journal.json` (both relative
to the working directory; pass `--pipeline examples/pipeline.yaml` to run an
example).

A pipeline is YAML; each step names a Go handler via `uses` and passes params via
`with`:

```yaml
name: demo
steps:
  - name: fetch
    uses: sleep
    with: { seconds: 2, message: "fetched 100 records" }
  - name: parse
    uses: sleep
    with: { seconds: 2, message: "parsed 100 records" }
    dependsOn: [fetch]
  - name: flaky-call
    uses: flaky
    with: { failUntil: 2 }
    retry: { maxAttempts: 4, baseDelay: 200ms, multiplier: 2, maxDelay: 2s }
```

Example pipelines: [examples/pipeline.yaml](examples/pipeline.yaml) (linear),
[examples/pipeline-retry.yaml](examples/pipeline-retry.yaml) (retries),
[examples/pipeline-dag.yaml](examples/pipeline-dag.yaml) (diamond DAG), and
[examples/pipeline-approval.yaml](examples/pipeline-approval.yaml) (a
human-in-the-loop gate).

### Human-in-the-loop demo

```sh
dr run --pipeline examples/pipeline-approval.yaml   # builds, then pauses at the gate
dr status --pipeline examples/pipeline-approval.yaml
touch .approved                                     # satisfy the external signal
dr run --pipeline examples/pipeline-approval.yaml   # gate clears; deploy proceeds
```

The `gate` handler reports `waiting` until its `signal` file exists; the run
pauses (exit 0) rather than failing, and a re-run re-checks. Once a gate is
approved its success is memoized like any other step.

### Resume demo

```sh
dr run --pipeline examples/pipeline.yaml      # kill it (Ctrl-C / SIGKILL) partway through
dr status --pipeline examples/pipeline.yaml   # succeeded steps are durable; the rest re-run
dr run --pipeline examples/pipeline.yaml      # resumes at the first step that isn't succeeded
```

## Design choices

- **Steps are code, wired by config.** Handlers are typed Go functions in a
  registry ([engine/handlers.go](engine/handlers.go)); the YAML only references
  and connects them. This mirrors Vercel's Workflow DevKit (steps *are* code) —
  type-safe and testable, at the cost of a rebuild to add a handler. (The
  alternative, steps as shell commands, would be more data-driven but lose type
  safety.)

- **Only `succeeded` is skipped on resume.** Other states are distinguished for
  reporting and retries: `running` (process crashed mid-step), `interrupted`
  (cooperative Ctrl-C), `failed` (exhausted retries). All of them re-run.

- **Atomic journal writes.** Each save writes a temp file, fsyncs, and renames
  over the target, so a crash mid-write can't corrupt the journal
  ([engine/journal.go](engine/journal.go)).

- **Content-addressed invalidation.** Folding upstream outputs into a step's hash
  means a downstream step re-runs only when an upstream's *actual output*
  changed — not merely because it re-executed. More correct than "upstream
  re-ran → re-run downstream," and it removes any dependence on execution order.

- **Parallelism via `errgroup`, fail-fast.** One goroutine per step waits on its
  dependencies' completion channels. The first error cancels the group;
  in-flight steps record `interrupted` and resume next run. The journal is
  guarded by a mutex (all mutations go through one `commit` path); verified with
  `go test -race`.

## Tests

```sh
go test -race ./...
```

Cover resume/skip, the interrupted-vs-failed distinction, content-addressed
invalidation, retries + backoff, DAG validation (cycles, unknown deps), parallel
execution, and upstream output passing.

## Status / roadmap

Phases 1–4 (linear runner + journal → input hashing → retries → DAG +
parallelism) plus the human-in-the-loop gate are done. Not yet built: a bounded
`--concurrency` limit and colored output.
