package engine

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// PipelineSpec is the on-disk pipeline definition (YAML).
type PipelineSpec struct {
	Name  string     `yaml:"name"`
	Steps []StepSpec `yaml:"steps"`
}

// StepSpec is one step as written in the config: a unique name, the registered
// handler to run (`uses`), its params (`with`), and its upstream dependencies
// (`dependsOn`, used for ordering/parallelism in Phase 4).
type StepSpec struct {
	Name      string     `yaml:"name"`
	Uses      string     `yaml:"uses"`
	With      Params     `yaml:"with"`
	DependsOn []string   `yaml:"dependsOn"`
	Retry     *RetrySpec `yaml:"retry"`
}

// RetrySpec is the optional per-step retry config. Durations are strings parsed
// with time.ParseDuration (e.g. "200ms", "5s"). Omit the block for no retries.
type RetrySpec struct {
	MaxAttempts int     `yaml:"maxAttempts"`
	BaseDelay   string  `yaml:"baseDelay"`
	MaxDelay    string  `yaml:"maxDelay"`
	Multiplier  float64 `yaml:"multiplier"`
}

// Params holds a step's bound parameters. All values are stored as strings so
// they hash canonically (Phase 2); UnmarshalYAML coerces scalars like `2` or
// `true` to their string form so the config can be written naturally.
type Params map[string]string

func (p *Params) UnmarshalYAML(value *yaml.Node) error {
	raw := map[string]any{}
	if err := value.Decode(&raw); err != nil {
		return err
	}
	out := make(Params, len(raw))
	for k, v := range raw {
		out[k] = fmt.Sprintf("%v", v)
	}
	*p = out
	return nil
}

// LoadPipelineSpec reads and parses a pipeline YAML file.
func LoadPipelineSpec(path string) (*PipelineSpec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s: %w", path, err)
	}
	var spec PipelineSpec
	if err := yaml.Unmarshal(data, &spec); err != nil {
		return nil, fmt.Errorf("parse pipeline %s: %w", path, err)
	}
	if len(spec.Steps) == 0 {
		return nil, fmt.Errorf("pipeline %s has no steps", path)
	}
	return &spec, nil
}

// Compile resolves each step's `uses` against the handler registry and binds its
// params, producing a runnable Pipeline. It rejects empty/duplicate names and
// unknown handlers up front so config errors surface before any work runs.
func (ps *PipelineSpec) Compile() (*Pipeline, error) {
	steps := make([]Step, 0, len(ps.Steps))
	seen := make(map[string]bool, len(ps.Steps))
	for _, s := range ps.Steps {
		if s.Name == "" {
			return nil, fmt.Errorf("step with empty name")
		}
		if seen[s.Name] {
			return nil, fmt.Errorf("duplicate step name %q", s.Name)
		}
		seen[s.Name] = true

		handler, ok := lookupHandler(s.Uses)
		if !ok {
			return nil, fmt.Errorf("step %q: unknown handler %q", s.Name, s.Uses)
		}
		policy, err := s.Retry.resolve()
		if err != nil {
			return nil, fmt.Errorf("step %q retry: %w", s.Name, err)
		}

		steps = append(steps, Step{
			Name:  s.Name,
			Spec:  s,
			Retry: policy,
			Run:   handler,
		})
	}
	return &Pipeline{Steps: steps}, nil
}
