package task

import (
	"context"
	"slices"
	"sync/atomic"
)

// Executor is the atomic unit of work executed by a LeafNode.
type Executor interface {
	Execute(ctx context.Context) error
}

type leafFunc func(ctx context.Context) error

func (f leafFunc) Execute(ctx context.Context) error { return f(ctx) }

// WorkUnit names a physical dimension of quantifiable work.
// The zero value is invalid and rejected by NewTree at build time.
type WorkUnit uint8

const (
	UnitBytes WorkUnit = iota + 1
	UnitObjects
)

func (u WorkUnit) valid() bool {
	return u == UnitBytes || u == UnitObjects
}

// Meter is an immutable point-in-time reading of a task's quantifiable work.
// Phase optionally names the running sub-stage within a single leaf (for
// example, "listing objects" -> "deleting objects").
type Meter struct {
	Unit       WorkUnit
	Done       int64
	Total      int64
	TotalExact bool
	Phase      string
}

// Metered is an optional read-only capability implemented by tasks with
// quantifiable progress.
type Metered interface {
	Meter() Meter
}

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
// Topology validation runs in NewTree so nested construction never panics.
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
// Topology validation runs in NewTree so nested construction never panics.
func Parallel(name string, children ...Node) *ParallelNode {
	return &ParallelNode{
		nodeMeta: nodeMeta{name: name},
		children: slices.Clone(children),
	}
}

// LeafNode wraps one atomic business operation.
type LeafNode struct {
	nodeMeta
	exec    Executor
	metered Metered
	record  atomic.Pointer[leafRecord]
}

// Leaf constructs a LeafNode with the given local segment name and executor.
// Topology validation runs in NewTree so nested construction never panics.
func Leaf(name string, exec Executor) *LeafNode {
	n := &LeafNode{
		nodeMeta: nodeMeta{name: name},
		exec:     exec,
	}
	if !isNilExecutor(exec) {
		if m, ok := exec.(Metered); ok {
			n.metered = m
		}
	}
	return n
}

// LeafFunc constructs a LeafNode backed by fn.
// Topology validation runs in NewTree so nested construction never panics.
func LeafFunc(name string, fn func(ctx context.Context) error) *LeafNode {
	var exec Executor
	if fn != nil {
		exec = leafFunc(fn)
	}
	return Leaf(name, exec)
}
