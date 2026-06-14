package engine

import "context"

// StepHandler is a named, reusable unit of work referenced by a step's `uses`
// field in the pipeline config. The registry is what keeps steps typed Go code
// (the Workflow DevKit model) while letting the config wire them together.
type StepHandler func(ctx context.Context, in StepInput) (string, error)

// StepInput carries the data a handler needs: the step's bound params, the
// current attempt number (1-based, increments on retry), and the outputs of its
// upstream dependencies keyed by step name.
type StepInput struct {
	Params   Params
	Attempt  int
	Upstream map[string]string
}

var registry = map[string]StepHandler{}

// Register adds a handler under name. Call it from an init() in the file that
// defines the handler.
func Register(name string, h StepHandler) {
	registry[name] = h
}

func lookupHandler(name string) (StepHandler, bool) {
	h, ok := registry[name]
	return h, ok
}
