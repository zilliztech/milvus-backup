package task

import (
	"errors"
	"maps"
	"time"
)

// State is the lifecycle state of a node in a task tree.
type State uint8

const (
	StatePending State = iota
	StateRunning
	StateSucceeded
	StateFailed
	StateCanceled
)

// Terminal reports whether s is a settled terminal state.
func (s State) Terminal() bool {
	return s == StateSucceeded || s == StateFailed || s == StateCanceled
}

type leafRecord struct {
	state     State
	err       error
	startTime time.Time
	endTime   time.Time
}

// NodeSnapshot is a point-in-time read-only projection of a node and its subtree.
// Path is the slash-joined path relative to the tree root ("" on the root itself).
type NodeSnapshot struct {
	Name      string
	Path      string
	Kind      Kind
	Role      Role
	Desc      string
	Slow      bool
	State     State
	Error     error
	StartTime time.Time
	EndTime   time.Time
	Labels    Labels
	Meter     *Meter
	Children  []NodeSnapshot
}

// Snapshot performs a lock-free post-order DFS over the immutable topology,
// reading each leaf's atomic state and Meter() and reducing bottom-up.
func (t *Tree) Snapshot() NodeSnapshot {
	if t == nil || t.root == nil {
		return NodeSnapshot{}
	}
	snap, _ := snapshotNode(t.root, "")
	return snap
}

func snapshotNode(node Node, relPath string) (NodeSnapshot, bool) {
	switch n := node.(type) {
	case *LeafNode:
		return snapshotLeaf(n, relPath), true
	case *SerialNode:
		return snapshotSerial(n, relPath)
	case *ParallelNode:
		return snapshotInterior(n.nodeMeta, relPath, KindParallel, n.children)
	default:
		return NodeSnapshot{}, false
	}
}

func snapshotLeaf(n *LeafNode, relPath string) NodeSnapshot {
	snap := NodeSnapshot{
		Name:   n.name,
		Path:   relPath,
		Kind:   KindLeaf,
		Desc:   n.desc,
		Slow:   n.slow || n.metered != nil,
		State:  StatePending,
		Labels: maps.Clone(n.labels),
	}
	if rec := n.record.Load(); rec != nil {
		snap.State = rec.state
		snap.Error = rec.err
		snap.StartTime = rec.startTime
		snap.EndTime = rec.endTime
	}
	if n.metered != nil {
		m := n.metered.Meter()
		switch {
		case snap.State == StateSucceeded:
			top := max(m.Done, m.Total)
			m.Done = top
			m.Total = top
			m.TotalExact = true
		case !m.TotalExact && m.Done > m.Total:
			m.Total = m.Done
		}
		if snap.State != StateRunning {
			m.Phase = ""
		}
		snap.Meter = &m
	}
	return snap
}

func snapshotSerial(n *SerialNode, relPath string) (NodeSnapshot, bool) {
	if len(n.setup) == 0 && len(n.teardown) == 0 {
		return snapshotInterior(n.nodeMeta, relPath, KindSerial, n.children)
	}

	snap, hasLeaves := snapshotInterior(n.nodeMeta, relPath, KindSerial, n.allChildren())
	for i := range n.setup {
		snap.Children[i].Role = RoleSetup
	}
	tdStart := len(n.setup) + len(n.children)
	for i := range n.teardown {
		snap.Children[tdStart+i].Role = RoleTeardown
	}
	return snap, hasLeaves
}

func snapshotInterior(meta nodeMeta, relPath string, kind Kind, rawChildren []Node) (NodeSnapshot, bool) {
	children := make([]NodeSnapshot, len(rawChildren))

	var (
		active, nPending, nSucceeded              int
		anyFailed, anyRunning, anyCancel, anySlow bool
		startTime, endTime                        time.Time
		failedErrs                                []error
		canceledErr                               error
		meters                                    []*Meter
	)

	for i, child := range rawChildren {
		childPath := child.nodeName()
		if relPath != "" {
			childPath = relPath + "/" + childPath
		}
		csnap, hasLeaves := snapshotNode(child, childPath)
		children[i] = csnap
		if !hasLeaves {
			continue
		}
		active++

		switch csnap.State {
		case StatePending:
			nPending++
		case StateRunning:
			anyRunning = true
		case StateSucceeded:
			nSucceeded++
		case StateFailed:
			anyFailed = true
			if csnap.Error != nil {
				failedErrs = append(failedErrs, csnap.Error)
			}
		case StateCanceled:
			anyCancel = true
			if canceledErr == nil {
				canceledErr = csnap.Error
			}
		}

		if !csnap.StartTime.IsZero() && (startTime.IsZero() || csnap.StartTime.Before(startTime)) {
			startTime = csnap.StartTime
		}
		if csnap.EndTime.After(endTime) {
			endTime = csnap.EndTime
		}
		if csnap.Meter != nil {
			meters = append(meters, csnap.Meter)
		}
		if csnap.Slow {
			anySlow = true
		}
	}

	if active == 0 {
		return NodeSnapshot{
			Name:     meta.name,
			Path:     relPath,
			Kind:     kind,
			Desc:     meta.desc,
			State:    StateSucceeded,
			Labels:   maps.Clone(meta.labels),
			Children: children,
		}, false
	}

	state := StateRunning
	switch {
	case anyRunning:
		state = StateRunning
	case anyFailed:
		state = StateFailed
	case nSucceeded == active:
		state = StateSucceeded
	case anyCancel:
		state = StateCanceled
	case nPending == active:
		state = StatePending
	}

	snap := NodeSnapshot{
		Name:      meta.name,
		Path:      relPath,
		Kind:      kind,
		Desc:      meta.desc,
		Slow:      anySlow,
		State:     state,
		StartTime: startTime,
		Labels:    maps.Clone(meta.labels),
		Meter:     reduceMeters(meters),
		Children:  children,
	}
	if state.Terminal() {
		snap.EndTime = endTime
	}
	switch state {
	case StateFailed:
		snap.Error = joinErrors(failedErrs)
	case StateCanceled:
		snap.Error = canceledErr
	}

	return snap, true
}

func reduceMeters(meters []*Meter) *Meter {
	if len(meters) == 0 {
		return nil
	}
	unit := meters[0].Unit
	var done, total int64
	exact := true
	for _, m := range meters {
		if m.Unit != unit {
			return nil
		}
		done += m.Done
		total += m.Total
		exact = exact && m.TotalExact
	}
	return &Meter{Unit: unit, Done: done, Total: total, TotalExact: exact}
}

func joinErrors(errs []error) error {
	switch len(errs) {
	case 0:
		return nil
	case 1:
		return errs[0]
	default:
		return errors.Join(errs...)
	}
}
