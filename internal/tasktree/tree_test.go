package tasktree

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ptrTask struct{}

func (*ptrTask) Execute(context.Context) {}

type valTask struct {
	called *atomic.Bool
}

func (v valTask) Execute(context.Context) { v.called.Store(true) }

func noopLeaf(name string) *LeafNode {
	return LeafFunc(name, func(context.Context) {})
}

func TestNew(t *testing.T) {
	t.Run("AllowsSameLocalNameAcrossDistinctBranchesAndValueTasks", func(t *testing.T) {
		var count atomic.Int64
		var valRan atomic.Bool
		countLeaf := func(name string) *LeafNode {
			return LeafFunc(name, func(context.Context) { count.Add(1) })
		}

		tree, err := New(Serial("restore",
			Leaf("db-ddl", valTask{called: &valRan}),
			Parallel("collections",
				Serial("coll:db.orders",
					countLeaf("ddl"),
					countLeaf("dml"),
				),
				Serial("coll:db.users",
					countLeaf("ddl"),
					countLeaf("dml"),
				),
			),
		))
		require.NoError(t, err)

		tree.Run(context.Background())
		assert.True(t, valRan.Load())
		assert.EqualValues(t, 4, count.Load())
	})

	t.Run("IsolatesVariadicInputSlicesAgainstCallerMutation", func(t *testing.T) {
		var ran atomic.Bool
		children := []Node{
			LeafFunc("original", func(context.Context) { ran.Store(true) }),
		}
		spec := Serial("root", Parallel("parts", children...))

		children[0] = noopLeaf("tampered")

		tree, err := New(spec)
		require.NoError(t, err)

		tree.Run(context.Background())
		assert.True(t, ran.Load())
	})

	t.Run("ReturnsErrorWithoutPanickingOnInvalidTopology", func(t *testing.T) {
		var typedNilSerial *SerialNode
		var typedNilParallel *ParallelNode
		var typedNilLeaf *LeafNode
		var typedNilTask *ptrTask
		shared := noopLeaf("step")

		cases := []struct {
			name    string
			root    Node
			wantErr string
		}{
			{name: "NilRoot", root: nil, wantErr: "nil root node"},
			{name: "TypedNilSerialRoot", root: typedNilSerial, wantErr: "nil root node"},
			{name: "TypedNilParallelRoot", root: typedNilParallel, wantErr: "nil root node"},
			{name: "TypedNilLeafRoot", root: typedNilLeaf, wantErr: "nil root node"},
			{name: "EmptyRootName", root: noopLeaf(""), wantErr: "empty root node name"},
			{name: "EmptyChildName", root: Serial("root", noopLeaf("")), wantErr: `empty child node name under "root"`},
			{name: "SlashInRootName", root: noopLeaf("a/b"), wantErr: "must not contain '/'"},
			{name: "SlashInChildName", root: Serial("root", noopLeaf("a/b")), wantErr: "must not contain '/'"},
			{name: "NilChildInSerial", root: Serial("root", nil), wantErr: `nil child at index 0 under "root"`},
			{name: "TypedNilSerialChild", root: Parallel("root", typedNilSerial), wantErr: `nil child at index 0 under "root"`},
			{name: "TypedNilParallelChild", root: Serial("root", typedNilParallel), wantErr: `nil child at index 0 under "root"`},
			{name: "TypedNilLeafChild", root: Parallel("root", typedNilLeaf), wantErr: `nil child at index 0 under "root"`},
			{name: "DuplicateSiblingUnderSerial", root: Serial("root", noopLeaf("a"), noopLeaf("a")), wantErr: `duplicate child name "a" under "root"`},
			{name: "DuplicateSiblingUnderParallel", root: Parallel("root", noopLeaf("a"), Serial("a")), wantErr: `duplicate child name "a" under "root"`},
			{name: "NestedInvalidLeafUnderValidParent", root: Serial("root", Parallel("sub", Leaf("bad", nil))), wantErr: `nil task at "root/sub/bad"`},
			{name: "NilLeafTask", root: Leaf("root", nil), wantErr: `nil task at "root"`},
			{name: "TypedNilLeafTask", root: Leaf("root", typedNilTask), wantErr: `nil task at "root"`},
			{name: "NilLeafFunc", root: LeafFunc("root", nil), wantErr: `nil task at "root"`},
			{name: "SharedNodeInSameTree", root: Parallel("root", Serial("b1", shared), Serial("b2", shared)), wantErr: `already attached at "root/b1/step"`},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tree, err := New(tc.root)
				require.Error(t, err)
				assert.Nil(t, tree)
				assert.Contains(t, err.Error(), tc.wantErr)
			})
		}
	})

	t.Run("NilTreeReceiverIsNoop", func(t *testing.T) {
		var nilTree *Tree
		assert.NotPanics(t, func() { nilTree.Run(context.Background()) })
	})
}

func TestRun(t *testing.T) {
	t.Run("SerialRunsChildrenInOrder", func(t *testing.T) {
		var order []string

		tree, err := New(Serial("job",
			LeafFunc("step-1", func(context.Context) { order = append(order, "step-1") }),
			LeafFunc("step-2", func(context.Context) { order = append(order, "step-2") }),
			LeafFunc("step-3", func(context.Context) { order = append(order, "step-3") }),
		))
		require.NoError(t, err)

		tree.Run(context.Background())
		assert.Equal(t, []string{"step-1", "step-2", "step-3"}, order)
	})

	t.Run("ParallelRunsChildrenConcurrentlyAndJoins", func(t *testing.T) {
		var inFlight, peak atomic.Int64

		makeBranch := func(name string) Node {
			return LeafFunc(name, func(context.Context) {
				cur := inFlight.Add(1)
				for {
					old := peak.Load()
					if cur <= old || peak.CompareAndSwap(old, cur) {
						break
					}
				}
				time.Sleep(time.Hour)
				inFlight.Add(-1)
			})
		}

		tree, err := New(Parallel("fanout",
			makeBranch("a"),
			makeBranch("b"),
			makeBranch("c"),
		))
		require.NoError(t, err)

		synctest.Test(t, func(t *testing.T) {
			tree.Run(context.Background())
		})

		assert.EqualValues(t, 3, peak.Load())
		assert.Zero(t, inFlight.Load())
	})

	t.Run("BulkFlushBarrierAllowsConcurrentDDLWhileGatingDML", func(t *testing.T) {
		var flushDone atomic.Bool
		var ddlRanDuringFlush atomic.Bool
		var dmlSawFlushDone atomic.Bool

		ddlCheck := make(chan struct{})

		tree, err := New(Parallel("collection-phase",
			Parallel("all-ddls",
				LeafFunc("coll-a-ddl", func(context.Context) {
					ddlRanDuringFlush.Store(!flushDone.Load())
					close(ddlCheck)
				}),
			),
			Serial("data-branch",
				LeafFunc("flush-all", func(context.Context) {
					<-ddlCheck
					flushDone.Store(true)
				}),
				Parallel("all-dmls",
					LeafFunc("coll-a-dml", func(context.Context) {
						dmlSawFlushDone.Store(flushDone.Load())
					}),
				),
			),
		))
		require.NoError(t, err)

		tree.Run(context.Background())
		assert.True(t, ddlRanDuringFlush.Load())
		assert.True(t, dmlSawFlushDone.Load())
	})

	t.Run("EmptyInteriorNodesAndCanceledContext", func(t *testing.T) {
		empty, err := New(Serial("root",
			Serial("empty-serial"),
			Parallel("empty-parallel"),
		))
		require.NoError(t, err)
		empty.Run(context.Background())

		// Pre-canceled context short-circuits at the root before running any leaf.
		preCanceled, preCancel := context.WithCancel(context.Background())
		preCancel()
		var preCalled atomic.Bool
		single, err := New(LeafFunc("never", func(context.Context) { preCalled.Store(true) }))
		require.NoError(t, err)
		single.Run(preCanceled)
		assert.False(t, preCalled.Load())

		// Mid-serial cancellation stops before launching downstream siblings.
		ctx, cancel := context.WithCancel(context.Background())
		var ran []string
		tree, err := New(Serial("job",
			LeafFunc("first", func(context.Context) {
				ran = append(ran, "first")
				cancel()
			}),
			LeafFunc("second", func(context.Context) {
				ran = append(ran, "second")
			}),
		))
		require.NoError(t, err)

		tree.Run(ctx)
		assert.Equal(t, []string{"first"}, ran)
	})
}
