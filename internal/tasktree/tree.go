package tasktree

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// Tree is a validated, immutable series-parallel task tree ready to run.
type Tree struct {
	root Node
}

// New validates the topology rooted at root via pre-order DFS and returns an
// executable Tree without panicking on invalid input.
func New(root Node) (*Tree, error) {
	if isNilNode(root) {
		return nil, errors.New("tasktree: nil root node")
	}
	name := root.nodeName()
	if err := validateName(name, ""); err != nil {
		return nil, err
	}

	visited := make(map[Node]string)
	if err := validateNode(root, name, visited); err != nil {
		return nil, err
	}

	return &Tree{root: root}, nil
}

// Run executes the task tree from the root under ctx.
func (t *Tree) Run(ctx context.Context) {
	if t == nil || t.root == nil {
		return
	}
	runNode(ctx, t.root)
}

func validateNode(node Node, path string, visited map[Node]string) error {
	if prevPath, dup := visited[node]; dup {
		return fmt.Errorf("tasktree: node %q already attached at %q", path, prevPath)
	}
	visited[node] = path

	switch n := node.(type) {
	case *SerialNode:
		return validateChildren(path, n.children, visited)
	case *ParallelNode:
		return validateChildren(path, n.children, visited)
	case *LeafNode:
		if isNilTask(n.task) {
			return fmt.Errorf("tasktree: nil task at %q", path)
		}
	}
	return nil
}

func validateChildren(parentPath string, children []Node, visited map[Node]string) error {
	seen := make(map[string]struct{}, len(children))
	for i, child := range children {
		if isNilNode(child) {
			return fmt.Errorf("tasktree: nil child at index %d under %q", i, parentPath)
		}
		cname := child.nodeName()
		if err := validateName(cname, parentPath); err != nil {
			return err
		}
		if _, dup := seen[cname]; dup {
			return fmt.Errorf("tasktree: duplicate child name %q under %q", cname, parentPath)
		}
		seen[cname] = struct{}{}

		if err := validateNode(child, parentPath+"/"+cname, visited); err != nil {
			return err
		}
	}
	return nil
}

func validateName(name, parentPath string) error {
	if name == "" {
		if parentPath == "" {
			return errors.New("tasktree: empty root node name")
		}
		return fmt.Errorf("tasktree: empty child node name under %q", parentPath)
	}
	if strings.ContainsRune(name, '/') {
		return fmt.Errorf("tasktree: node name %q must not contain '/'", name)
	}
	return nil
}

func isNilNode(node Node) bool {
	return node == nil || reflect.ValueOf(node).IsNil()
}

func isNilTask(task LeafTask) bool {
	if task == nil {
		return true
	}
	rv := reflect.ValueOf(task)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func runNode(ctx context.Context, node Node) {
	if ctx.Err() != nil {
		return
	}

	switch n := node.(type) {
	case *SerialNode:
		for _, child := range n.children {
			if ctx.Err() != nil {
				return
			}
			runNode(ctx, child)
		}
	case *ParallelNode:
		var wg sync.WaitGroup
		for _, child := range n.children {
			wg.Go(func() {
				runNode(ctx, child)
			})
		}
		wg.Wait()
	case *LeafNode:
		n.task.Execute(ctx)
	}
}
