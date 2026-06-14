package engine

import (
	"fmt"
	"strings"
)

// validateDAG checks that every dependency refers to a real step and that the
// graph is acyclic. It must pass before scheduling, since the scheduler waits on
// dependency completion and a cycle would deadlock.
func validateDAG(steps []Step) error {
	deps := make(map[string][]string, len(steps))
	exists := make(map[string]bool, len(steps))
	for _, s := range steps {
		exists[s.Name] = true
		deps[s.Name] = s.Spec.DependsOn
	}

	for _, s := range steps {
		for _, d := range s.Spec.DependsOn {
			if d == s.Name {
				return fmt.Errorf("step %q depends on itself", s.Name)
			}
			if !exists[d] {
				return fmt.Errorf("step %q depends on unknown step %q", s.Name, d)
			}
		}
	}

	// Cycle detection via DFS with white/gray/black coloring; a gray node reached
	// again is a back-edge, i.e. a cycle.
	const (
		white = iota
		gray
		black
	)
	color := make(map[string]int, len(steps))

	var visit func(name string, path []string) error
	visit = func(name string, path []string) error {
		color[name] = gray
		for _, dep := range deps[name] {
			switch color[dep] {
			case gray:
				return fmt.Errorf("dependency cycle: %s", strings.Join(append(path, name, dep), " -> "))
			case white:
				if err := visit(dep, append(path, name)); err != nil {
					return err
				}
			}
		}
		color[name] = black
		return nil
	}

	for _, s := range steps {
		if color[s.Name] == white {
			if err := visit(s.Name, nil); err != nil {
				return err
			}
		}
	}
	return nil
}
