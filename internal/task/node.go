package task

import (
	"context"
	"maps"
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

// Labels attach read-only domain dimensions (e.g., {"coll": "db.orders"} or
// {"source": "backup_a"}) to a node so renderers and transport layers can
// project domain views from tree snapshots without coupling the engine.
type Labels map[string]string

// Describer is an optional read-only capability implemented by tasks that can
// summarize their planned action for plan inspection (--explain). Describe is
// called once when the LeafNode is constructed so the description stays
// immutable and never races with Execute.
type Describer interface {
	Describe() string
}

// Kind identifies the structural role of a node in a task tree.
//
//go:generate stringer -type=Kind -linecomment
type Kind uint8

const (
	KindLeaf     Kind = iota // leaf
	KindSerial               // serial
	KindParallel             // parallel
)

// Role identifies whether a child node performs main work or manages transient
// setup/teardown lifecycle for its enclosing SerialNode.
//
//go:generate stringer -type=Role -linecomment
type Role uint8

const (
	RoleWork     Role = iota // work
	RoleSetup                // setup
	RoleTeardown             // teardown
)

// Node is the closed sum-type interface implemented by *SerialNode,
// *ParallelNode, and *LeafNode.
type Node interface {
	nodeName() string
}

type nodeMeta struct {
	name   string
	desc   string
	labels Labels
}

func (m nodeMeta) nodeName() string { return m.name }

func (m *nodeMeta) setLabels(labels Labels) {
	if len(labels) == 0 {
		return
	}
	if m.labels == nil {
		m.labels = make(Labels, len(labels))
	}
	maps.Copy(m.labels, labels)
}

// SerialNode executes its setup leaves, children, and teardown leaves in order,
// expressing sequential barriers through child ordering and RAII resource
// lifecycles through setup/teardown hooks.
type SerialNode struct {
	nodeMeta
	setup    []*LeafNode
	children []Node
	teardown []*LeafNode
}

// Serial constructs a SerialNode with the given local segment name and children.
// Topology validation runs in NewTree so nested construction never panics.
func Serial(name string, children ...Node) *SerialNode {
	return &SerialNode{
		nodeMeta: nodeMeta{name: name},
		children: slices.Clone(children),
	}
}

// WithSetup appends transient setup leaves that run in declaration order before
// children and returns n for fluent chaining.
func (n *SerialNode) WithSetup(leaves ...*LeafNode) *SerialNode {
	n.setup = append(n.setup, leaves...)
	return n
}

// WithTeardown appends transient teardown leaves that always run in declaration
// order under a non-canceled context once execution enters n (unless ctx was
// already canceled before entry) and returns n for fluent chaining.
func (n *SerialNode) WithTeardown(leaves ...*LeafNode) *SerialNode {
	n.teardown = append(n.teardown, leaves...)
	return n
}

func (n *SerialNode) allChildren() []Node {
	if len(n.setup) == 0 && len(n.teardown) == 0 {
		return n.children
	}
	all := make([]Node, 0, len(n.setup)+len(n.children)+len(n.teardown))
	for _, s := range n.setup {
		all = append(all, s)
	}
	all = append(all, n.children...)
	for _, td := range n.teardown {
		all = append(all, td)
	}
	return all
}

// WithLabels attaches domain labels to n before NewTree freezes the topology.
func (n *SerialNode) WithLabels(labels Labels) *SerialNode {
	n.setLabels(labels)
	return n
}

// WithDesc attaches a static human-readable summary to the node for plan
// inspection (--explain) and returns n for fluent chaining.
func (n *SerialNode) WithDesc(desc string) *SerialNode {
	n.desc = desc
	return n
}

// ParallelNode fans out all children concurrently and waits for all of them to finish.
type ParallelNode struct {
	nodeMeta
	children []Node
	sem      *Sem
}

// Parallel constructs a ParallelNode with the given local segment name and children.
// Topology validation runs in NewTree so nested construction never panics.
func Parallel(name string, children ...Node) *ParallelNode {
	return &ParallelNode{
		nodeMeta: nodeMeta{name: name},
		children: slices.Clone(children),
	}
}

// WithSem attaches a concurrency semaphore limiting how many children of n run
// simultaneously and returns n for fluent chaining. Passing nil leaves n unbounded.
func (n *ParallelNode) WithSem(sem *Sem) *ParallelNode {
	n.sem = sem
	return n
}

// WithLabels attaches domain labels to n before NewTree freezes the topology.
func (n *ParallelNode) WithLabels(labels Labels) *ParallelNode {
	n.setLabels(labels)
	return n
}

// WithDesc attaches a static human-readable summary to the node for plan
// inspection (--explain) and returns n for fluent chaining.
func (n *ParallelNode) WithDesc(desc string) *ParallelNode {
	n.desc = desc
	return n
}

// LeafNode wraps one atomic business operation.
type LeafNode struct {
	nodeMeta
	exec    Executor
	metered Metered
	sem     *Sem
	slow    bool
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
		if d, ok := exec.(Describer); ok {
			n.desc = d.Describe()
		}
	}
	return n
}

// WithLabels attaches domain labels to n before NewTree freezes the topology.
func (n *LeafNode) WithLabels(labels Labels) *LeafNode {
	n.setLabels(labels)
	return n
}

// WithSem attaches a concurrency semaphore that n acquires before transitioning
// from Pending to Running and returns n for fluent chaining. Passing nil leaves
// n unbounded.
func (n *LeafNode) WithSem(sem *Sem) *LeafNode {
	n.sem = sem
	return n
}

// WithSlow marks n as a slow unmetered leaf (such as flush-all or flush-coll)
// whose wall-clock time is spent waiting on remote state without a quantifiable
// meter. Leaves implementing Metered are implicitly slow.
func (n *LeafNode) WithSlow() *LeafNode {
	n.slow = true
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
