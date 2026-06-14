package engine

// Step is one unit of work, identified by a unique Name. The name is the
// memoization key: a succeeded step keyed by this name is skipped on resume.
//
// Run is the step's handler (the same signature as a registry handler). Spec is
// the config that produced the step, retained for input hashing (Phase 2) and
// dependency resolution (Phase 4). Retry is the resolved retry policy.
type Step struct {
	Name  string
	Run   StepHandler
	Spec  StepSpec
	Retry RetryPolicy
}

// Pipeline is an ordered list of steps executed front to back. Later phases use
// Spec.DependsOn for topological ordering and parallelism; for now file order is
// execution order.
type Pipeline struct {
	Steps []Step
}
