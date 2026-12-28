package task

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Tree is a validated, immutable series-parallel task tree ready to run.
type Tree struct {
	root Node
}

// NewTree validates the topology rooted at root via pre-order DFS and returns
// an executable Tree without panicking on invalid input.
func NewTree(root Node) (*Tree, error) {
	if isNilNode(root) {
		return nil, errors.New("task: nil root node")
	}
	name := root.nodeName()
	if err := validateName(name, ""); err != nil {
		return nil, err
	}

	visited := make(map[Node]string)
	if err := validateNode(root, name, visited, nil); err != nil {
		return nil, err
	}

	return &Tree{root: root}, nil
}

// Run executes the task tree from the root under ctx and returns the
// deterministic root-cause error (in declaration order) on failure, or
// ctx.Err() if canceled externally.
func (t *Tree) Run(ctx context.Context) error {
	if t == nil || t.root == nil {
		return nil
	}

	if err := ctx.Err(); err != nil {
		cancelSubtree(t.root, err)
		return err
	}

	runNode(ctx, t.root)

	snap := t.Snapshot()
	switch snap.State {
	case StateFailed, StateCanceled:
		return snap.Error
	default:
		return nil
	}
}

func validateNode(node Node, path string, visited map[Node]string, ancestors []*Sem) error {
	if prevPath, dup := visited[node]; dup {
		return fmt.Errorf("task: node %q already attached at %q", path, prevPath)
	}
	visited[node] = path

	switch n := node.(type) {
	case *SerialNode:
		return validateSerial(path, n, visited, ancestors)
	case *ParallelNode:
		childAncestors, err := validateSem(n.sem, path, ancestors)
		if err != nil {
			return err
		}
		return validateChildren(path, n.children, visited, childAncestors)
	case *LeafNode:
		if isNilExecutor(n.exec) {
			return fmt.Errorf("task: nil task at %q", path)
		}
		if _, err := validateSem(n.sem, path, ancestors); err != nil {
			return err
		}
		if n.metered != nil {
			if unit := n.metered.Meter().Unit; !unit.valid() {
				return fmt.Errorf("task: invalid meter unit %d at %q", unit, path)
			}
		}
	}
	return nil
}

func validateSem(sem *Sem, path string, ancestors []*Sem) ([]*Sem, error) {
	if sem == nil {
		return ancestors, nil
	}
	if sem.name == "" {
		return nil, fmt.Errorf("task: empty semaphore name at %q", path)
	}
	if sem.limit <= 0 || sem.w == nil {
		return nil, fmt.Errorf("task: invalid semaphore %q limit %d at %q", sem.name, sem.limit, path)
	}
	if slices.Contains(ancestors, sem) {
		return nil, fmt.Errorf("task: semaphore %q re-entered at %q", sem.name, path)
	}
	if len(ancestors) > 0 {
		parent := ancestors[len(ancestors)-1]
		if sem.rank <= parent.rank {
			return nil, fmt.Errorf("task: semaphore %q (rank %d) at %q must outrank ancestor %q (rank %d)",
				sem.name, sem.rank, path, parent.name, parent.rank)
		}
	}
	return append(slices.Clip(ancestors), sem), nil
}

func validateSerial(parentPath string, n *SerialNode, visited map[Node]string, ancestors []*Sem) error {
	seen := make(map[string]struct{}, len(n.setup)+len(n.children)+len(n.teardown))
	for i, s := range n.setup {
		if err := validateChild(parentPath, "setup leaf", i, s, seen, visited, ancestors); err != nil {
			return err
		}
	}
	for i, child := range n.children {
		if err := validateChild(parentPath, "child", i, child, seen, visited, ancestors); err != nil {
			return err
		}
	}
	for i, td := range n.teardown {
		if err := validateChild(parentPath, "teardown leaf", i, td, seen, visited, ancestors); err != nil {
			return err
		}
	}
	return nil
}

func validateChildren(parentPath string, children []Node, visited map[Node]string, ancestors []*Sem) error {
	seen := make(map[string]struct{}, len(children))
	for i, child := range children {
		if err := validateChild(parentPath, "child", i, child, seen, visited, ancestors); err != nil {
			return err
		}
	}
	return nil
}

func validateChild(parentPath, kindLabel string, i int, child Node, seen map[string]struct{}, visited map[Node]string, ancestors []*Sem) error {
	if isNilNode(child) {
		return fmt.Errorf("task: nil %s at index %d under %q", kindLabel, i, parentPath)
	}
	cname := child.nodeName()
	if err := validateName(cname, parentPath); err != nil {
		return err
	}
	if _, dup := seen[cname]; dup {
		return fmt.Errorf("task: duplicate child name %q under %q", cname, parentPath)
	}
	seen[cname] = struct{}{}

	return validateNode(child, parentPath+"/"+cname, visited, ancestors)
}

func validateName(name, parentPath string) error {
	if name == "" {
		if parentPath == "" {
			return errors.New("task: empty root node name")
		}
		return fmt.Errorf("task: empty child node name under %q", parentPath)
	}
	if strings.ContainsRune(name, '/') {
		return fmt.Errorf("task: node name %q must not contain '/'", name)
	}
	return nil
}

func isNilNode(node Node) bool {
	return node == nil || reflect.ValueOf(node).IsNil()
}

func isNilExecutor(exec Executor) bool {
	if exec == nil {
		return true
	}
	rv := reflect.ValueOf(exec)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// runNode executes node under ctx and reports whether the subtree hit a
// genuine task failure (StateFailed) as opposed to succeeding or stopping on
// context cancellation.
func runNode(ctx context.Context, node Node) bool {
	switch n := node.(type) {
	case *SerialNode:
		return runSerial(ctx, n)

	case *ParallelNode:
		return runParallel(ctx, n)

	case *LeafNode:
		return runLeaf(ctx, n)
	}

	return false
}

func runParallel(ctx context.Context, n *ParallelNode) bool {
	if len(n.children) == 0 {
		return false
	}
	if err := ctx.Err(); err != nil {
		cancelSubtree(n, err)
		return false
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var failed atomic.Bool
	var wg sync.WaitGroup
	for i, child := range n.children {
		if n.sem != nil {
			if err := n.sem.acquire(subCtx); err != nil {
				for _, rest := range n.children[i:] {
					cancelSubtree(rest, err)
				}
				break
			}
			if err := subCtx.Err(); err != nil {
				n.sem.release()
				for _, rest := range n.children[i:] {
					cancelSubtree(rest, err)
				}
				break
			}
		}
		wg.Go(func() {
			if n.sem != nil {
				defer n.sem.release()
			}
			if runNode(subCtx, child) {
				failed.Store(true)
				cancel()
			}
		})
	}
	wg.Wait()
	return failed.Load()
}

func runLeaf(ctx context.Context, n *LeafNode) bool {
	if err := ctx.Err(); err != nil {
		cancelLeaf(n, err)
		return false
	}

	if n.sem != nil {
		if err := n.sem.acquire(ctx); err != nil {
			cancelLeaf(n, err)
			return false
		}
		defer n.sem.release()
		if err := ctx.Err(); err != nil {
			cancelLeaf(n, err)
			return false
		}
	}

	start := time.Now()
	n.record.Store(&leafRecord{
		state:     StateRunning,
		startTime: start,
	})

	err := n.exec.Execute(ctx)
	end := time.Now()
	if err == nil {
		n.record.Store(&leafRecord{
			state:     StateSucceeded,
			startTime: start,
			endTime:   end,
		})
		return false
	}

	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		n.record.Store(&leafRecord{
			state:     StateCanceled,
			err:       ctxErr,
			startTime: start,
			endTime:   end,
		})
		return false
	}

	n.record.Store(&leafRecord{
		state:     StateFailed,
		err:       err,
		startTime: start,
		endTime:   end,
	})
	return true
}

func runSerial(ctx context.Context, n *SerialNode) (failed bool) {
	if err := ctx.Err(); err != nil {
		cancelSubtree(n, err)
		return false
	}

	if len(n.teardown) > 0 {
		defer func() {
			cleanupCtx := context.WithoutCancel(ctx)
			for _, td := range n.teardown {
				if runNode(cleanupCtx, td) {
					failed = true
				}
			}
		}()
	}

	for i, s := range n.setup {
		if err := ctx.Err(); err != nil {
			for _, rest := range n.setup[i:] {
				cancelLeaf(rest, err)
			}
			for _, child := range n.children {
				cancelSubtree(child, err)
			}
			return false
		}
		if runNode(ctx, s) {
			return true
		}
	}

	for i, child := range n.children {
		if err := ctx.Err(); err != nil {
			for _, rest := range n.children[i:] {
				cancelSubtree(rest, err)
			}
			return false
		}
		if runNode(ctx, child) {
			return true
		}
	}

	return false
}

func cancelSubtree(node Node, err error) {
	switch n := node.(type) {
	case *LeafNode:
		cancelLeaf(n, err)
	case *SerialNode:
		for _, s := range n.setup {
			cancelLeaf(s, err)
		}
		for _, child := range n.children {
			cancelSubtree(child, err)
		}
		for _, td := range n.teardown {
			cancelLeaf(td, err)
		}
	case *ParallelNode:
		for _, child := range n.children {
			cancelSubtree(child, err)
		}
	}
}

func cancelLeaf(n *LeafNode, err error) {
	now := time.Now()
	n.record.Store(&leafRecord{
		state:   StateCanceled,
		err:     err,
		endTime: now,
	})
}
