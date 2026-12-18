package tasktree

import (
	"context"
	"slices"
)

// LeafTask is the atomic unit of work executed by a LeafNode.
type LeafTask interface {
	Execute(ctx context.Context)
}

type leafFunc func(ctx context.Context)

func (f leafFunc) Execute(ctx context.Context) { f(ctx) }

// Node is the closed sum-type interface implemented by *SerialNode,
// *ParallelNode, and *LeafNode.
type Node interface {
	nodeName() string
}

type nodeMeta struct {
	name string
}

func (m nodeMeta) nodeName() string { return m.name }

// SerialNode executes its children strictly in order (0..N-1), expressing
// sequential barriers through child ordering alone.
type SerialNode struct {
	nodeMeta
	children []Node
}

// Serial constructs a SerialNode with the given local segment name and children.
// Topology validation runs in New so nested construction never panics.
func Serial(name string, children ...Node) *SerialNode {
	return &SerialNode{
		nodeMeta: nodeMeta{name: name},
		children: slices.Clone(children),
	}
}

// ParallelNode fans out all children concurrently and waits for all of them to finish.
type ParallelNode struct {
	nodeMeta
	children []Node
}

// Parallel constructs a ParallelNode with the given local segment name and children.
// Topology validation runs in New so nested construction never panics.
func Parallel(name string, children ...Node) *ParallelNode {
	return &ParallelNode{
		nodeMeta: nodeMeta{name: name},
		children: slices.Clone(children),
	}
}

// LeafNode wraps one atomic business operation.
type LeafNode struct {
	nodeMeta
	task LeafTask
}

// Leaf constructs a LeafNode with the given local segment name and task.
// Topology validation runs in New so nested construction never panics.
func Leaf(name string, task LeafTask) *LeafNode {
	return &LeafNode{
		nodeMeta: nodeMeta{name: name},
		task:     task,
	}
}

// LeafFunc constructs a LeafNode backed by fn.
// Topology validation runs in New so nested construction never panics.
func LeafFunc(name string, fn func(ctx context.Context)) *LeafNode {
	var task LeafTask
	if fn != nil {
		task = leafFunc(fn)
	}
	return Leaf(name, task)
}
