package pg

import (
	"fmt"

	"github.com/specterops/dawgs/drivers/pg/model"
	"github.com/specterops/dawgs/graph"
)

// GraphTarget retains lazy explicit selection independently of SQL ownership.
// Its zero value uses the caller's configured default. Use on the operation's
// execution goroutine; neither assignment nor construction performs metadata I/O.
type GraphTarget struct {
	// schema retains the explicitly supplied target, including an empty name.
	schema graph.Graph

	// explicit distinguishes an explicit empty name from default selection.
	explicit bool

	// selected caches a successful lookup until the next explicit assignment.
	selected *model.Graph
}

// Set records a lazy target and invalidates an earlier successful resolution.
func (s *GraphTarget) Set(schema graph.Graph) {
	s.schema, s.explicit, s.selected = schema, true, nil
}

// Resolve consults the default only when no target was assigned, or performs
// the caller's supplied lookup once per successful explicit selection. Missing
// targets remain retryable; superseded targets are never looked up.
func (s *GraphTarget) Resolve(defaultGraph func() (model.Graph, bool), lookup func(graph.Graph) (model.Graph, error)) (model.Graph, error) {
	if !s.explicit {
		if target, found := defaultGraph(); found {
			return target, nil
		}

		return model.Graph{}, fmt.Errorf("driver operation requires a graph target to be set")
	}
	if s.selected != nil {
		return *s.selected, nil
	}

	if target, err := lookup(s.schema); err != nil {
		return model.Graph{}, err
	} else {
		s.selected = &target
		return target, nil
	}
}
