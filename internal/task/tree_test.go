package task

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ptrTask struct{}

func (*ptrTask) Execute(context.Context) error { return nil }

type valTask struct {
	called *atomic.Bool
}

func (v valTask) Execute(context.Context) error {
	v.called.Store(true)
	return nil
}

type fakeMeteredTask struct {
	unit  WorkUnit
	done  atomic.Int64
	total atomic.Int64
	exact atomic.Bool
	phase atomic.Value
	fn    func(ctx context.Context) error
}

func (f *fakeMeteredTask) Execute(ctx context.Context) error {
	if f.fn != nil {
		return f.fn(ctx)
	}
	return nil
}

func (f *fakeMeteredTask) Meter() Meter {
	phase, _ := f.phase.Load().(string)
	return Meter{
		Unit:       f.unit,
		Done:       f.done.Load(),
		Total:      f.total.Load(),
		TotalExact: f.exact.Load(),
		Phase:      phase,
	}
}

func noopLeaf(name string) *LeafNode {
	return LeafFunc(name, func(context.Context) error { return nil })
}

func TestNewTree(t *testing.T) {
	t.Run("AllowsSameLocalNameAcrossDistinctBranchesAndValueTasks", func(t *testing.T) {
		var count atomic.Int64
		var valRan atomic.Bool
		countLeaf := func(name string) *LeafNode {
			return LeafFunc(name, func(context.Context) error {
				count.Add(1)
				return nil
			})
		}

		tree, err := NewTree(Serial("restore",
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

		require.NoError(t, tree.Run(context.Background()))
		assert.True(t, valRan.Load())
		assert.EqualValues(t, 4, count.Load())
	})

	t.Run("IsolatesVariadicInputSlicesAgainstCallerMutation", func(t *testing.T) {
		var ran atomic.Bool
		children := []Node{
			LeafFunc("original", func(context.Context) error {
				ran.Store(true)
				return nil
			}),
		}
		spec := Serial("root", Parallel("parts", children...))

		children[0] = noopLeaf("tampered")

		tree, err := NewTree(spec)
		require.NoError(t, err)

		require.NoError(t, tree.Run(context.Background()))
		assert.True(t, ran.Load())
	})

	t.Run("ReturnsErrorWithoutPanickingOnInvalidTopology", func(t *testing.T) {
		var typedNilSerial *SerialNode
		var typedNilParallel *ParallelNode
		var typedNilLeaf *LeafNode
		var typedNilTask *ptrTask
		shared := noopLeaf("step")
		badUnitTask := &fakeMeteredTask{unit: 0}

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
			{name: "InvalidZeroMeterUnit", root: Serial("root", Leaf("m", badUnitTask)), wantErr: `invalid meter unit 0 at "root/m"`},
			{name: "NilSetupLeaf", root: Serial("root", noopLeaf("work")).WithSetup(nil), wantErr: `nil setup leaf at index 0 under "root"`},
			{name: "NilTeardownLeaf", root: Serial("root", noopLeaf("work")).WithTeardown(nil), wantErr: `nil teardown leaf at index 0 under "root"`},
			{name: "DuplicateSetupAndChildName", root: Serial("root", noopLeaf("a")).WithSetup(noopLeaf("a")), wantErr: `duplicate child name "a" under "root"`},
			{name: "DuplicateChildAndTeardownName", root: Serial("root", noopLeaf("a")).WithTeardown(noopLeaf("a")), wantErr: `duplicate child name "a" under "root"`},
			{name: "DuplicateSetupAndTeardownName", root: Serial("root").WithSetup(noopLeaf("a")).WithTeardown(noopLeaf("a")), wantErr: `duplicate child name "a" under "root"`},
			{name: "SharedLeafInSetupAndTeardown", root: Serial("root").WithSetup(shared).WithTeardown(shared), wantErr: `duplicate child name "step" under "root"`},
			{name: "NilSetupExecutor", root: Serial("root", noopLeaf("work")).WithSetup(Leaf("init", nil)), wantErr: `nil task at "root/init"`},
			{name: "NilTeardownExecutor", root: Serial("root", noopLeaf("work")).WithTeardown(Leaf("close", nil)), wantErr: `nil task at "root/close"`},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tree, err := NewTree(tc.root)
				require.Error(t, err)
				assert.Nil(t, tree)
				assert.Contains(t, err.Error(), tc.wantErr)
			})
		}
	})

	t.Run("NilTreeReceiverIsNoop", func(t *testing.T) {
		var nilTree *Tree
		assert.NoError(t, nilTree.Run(context.Background()))
		assert.Equal(t, NodeSnapshot{}, nilTree.Snapshot())
	})
}

func TestRun(t *testing.T) {
	t.Run("SerialRunsChildrenInOrderAndStopsOnFailure", func(t *testing.T) {
		var order []string
		boom := errors.New("step-2 boom")

		tree, err := NewTree(Serial("job",
			LeafFunc("step-1", func(context.Context) error {
				order = append(order, "step-1")
				return nil
			}),
			LeafFunc("step-2", func(context.Context) error {
				order = append(order, "step-2")
				return boom
			}),
			LeafFunc("step-3", func(context.Context) error {
				order = append(order, "step-3")
				return nil
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, boom)
		assert.Equal(t, []string{"step-1", "step-2"}, order)

		snap := tree.Snapshot()
		assert.Equal(t, StateFailed, snap.State)
		assert.ErrorIs(t, snap.Error, boom)
		require.Len(t, snap.Children, 3)
		assert.Equal(t, StateSucceeded, snap.Children[0].State)
		assert.Equal(t, StateFailed, snap.Children[1].State)
		assert.Equal(t, StatePending, snap.Children[2].State)
	})

	t.Run("ParallelRunsChildrenConcurrentlyAndJoins", func(t *testing.T) {
		var inFlight, peak atomic.Int64

		makeBranch := func(name string) Node {
			return LeafFunc(name, func(context.Context) error {
				cur := inFlight.Add(1)
				for {
					old := peak.Load()
					if cur <= old || peak.CompareAndSwap(old, cur) {
						break
					}
				}
				time.Sleep(time.Hour)
				inFlight.Add(-1)
				return nil
			})
		}

		tree, err := NewTree(Parallel("fanout",
			makeBranch("a"),
			makeBranch("b"),
			makeBranch("c"),
		))
		require.NoError(t, err)

		synctest.Test(t, func(t *testing.T) {
			require.NoError(t, tree.Run(context.Background()))
		})

		assert.EqualValues(t, 3, peak.Load())
		assert.Zero(t, inFlight.Load())
		assert.Equal(t, StateSucceeded, tree.Snapshot().State)
	})

	t.Run("ParallelFailureCancelsSiblingsAndDistinguishesFailedFromCanceled", func(t *testing.T) {
		rootBoom := errors.New("disk full")
		siblingStarted := make(chan struct{})

		tree, err := NewTree(Parallel("fanout",
			LeafFunc("victim", func(ctx context.Context) error {
				close(siblingStarted)
				<-ctx.Done()
				return ctx.Err()
			}),
			LeafFunc("culprit", func(context.Context) error {
				<-siblingStarted
				return rootBoom
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, rootBoom)
		assert.NotErrorIs(t, err, context.Canceled)

		snap := tree.Snapshot()
		assert.Equal(t, StateFailed, snap.State)
		assert.Equal(t, rootBoom, snap.Error)
		assert.Equal(t, StateCanceled, snap.Children[0].State)
		assert.Equal(t, StateFailed, snap.Children[1].State)
	})

	t.Run("ParallelJoinsMultipleGenuineFailuresInDeclarationOrder", func(t *testing.T) {
		errA := errors.New("err-a")
		errB := errors.New("err-b")
		aEntered := make(chan struct{})
		bReady := make(chan struct{})

		tree, err := NewTree(Parallel("fanout",
			LeafFunc("a", func(context.Context) error {
				close(aEntered)
				<-bReady
				return errA
			}),
			LeafFunc("b", func(context.Context) error {
				<-aEntered
				close(bReady)
				return errB
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, errA)
		require.ErrorIs(t, err, errB)
		assert.Equal(t, "err-a\nerr-b", err.Error())
	})

	t.Run("EmptyInteriorNodesAndCanceledContext", func(t *testing.T) {
		empty, err := NewTree(Serial("root",
			Serial("empty-serial"),
			Parallel("empty-parallel"),
		))
		require.NoError(t, err)
		require.NoError(t, empty.Run(context.Background()))
		assert.Equal(t, StateSucceeded, empty.Snapshot().State)

		// Pre-canceled context short-circuits at the root before running any leaf.
		preCanceled, preCancel := context.WithCancel(context.Background())
		preCancel()
		var preCalled atomic.Bool
		single, err := NewTree(LeafFunc("never", func(context.Context) error {
			preCalled.Store(true)
			return nil
		}))
		require.NoError(t, err)
		assert.ErrorIs(t, single.Run(preCanceled), context.Canceled)
		assert.False(t, preCalled.Load())
		assert.Equal(t, StateCanceled, single.Snapshot().State)

		// Mid-serial cancellation marks downstream queued siblings Canceled.
		ctx, cancel := context.WithCancel(context.Background())
		var ran []string
		tree, err := NewTree(Serial("job",
			LeafFunc("first", func(context.Context) error {
				ran = append(ran, "first")
				cancel()
				return nil
			}),
			LeafFunc("second", func(context.Context) error {
				ran = append(ran, "second")
				return nil
			}),
		))
		require.NoError(t, err)

		assert.ErrorIs(t, tree.Run(ctx), context.Canceled)
		assert.Equal(t, []string{"first"}, ran)
		snap := tree.Snapshot()
		assert.Equal(t, StateCanceled, snap.State)
		assert.True(t, snap.State.Terminal())
		assert.Equal(t, StateSucceeded, snap.Children[0].State)
		assert.Equal(t, StateCanceled, snap.Children[1].State)
	})
}

func TestSnapshotMeterAndFastSlowRollup(t *testing.T) {
	t.Run("PullsLiveMeterIgnoresFastSiblingsAndNormalizesOnSuccess", func(t *testing.T) {
		gate := make(chan struct{})
		entered := make(chan struct{})

		delTask := &fakeMeteredTask{
			unit: UnitObjects,
			fn: func(context.Context) error {
				close(entered)
				<-gate
				return nil
			},
		}
		delTask.total.Store(100)
		delTask.done.Store(40)

		tree, err := NewTree(Serial("delete",
			Parallel("empty-pre"),
			Leaf("delete-objects", delTask),
			LeafFunc("remove-empty-dirs", func(context.Context) error { return nil }),
		))
		require.NoError(t, err)

		// Before Run, empty interior sibling must not skew Pending to Running,
		// and pending Metered leaf already contributes its reading.
		before := tree.Snapshot()
		assert.Equal(t, StatePending, before.State)
		require.NotNil(t, before.Meter)
		assert.Equal(t, Meter{Unit: UnitObjects, Done: 40, Total: 100, TotalExact: false}, *before.Meter)

		done := make(chan error, 1)
		go func() {
			done <- tree.Run(context.Background())
		}()

		<-entered
		mid := tree.Snapshot()
		assert.Equal(t, StateRunning, mid.State)
		assert.False(t, mid.StartTime.IsZero())
		assert.True(t, mid.EndTime.IsZero())
		require.NotNil(t, mid.Meter)
		assert.EqualValues(t, 40, mid.Meter.Done)
		assert.False(t, mid.Meter.TotalExact)

		delTask.exact.Store(true)
		midExact := tree.Snapshot()
		require.NotNil(t, midExact.Meter)
		assert.True(t, midExact.Meter.TotalExact)

		close(gate)
		require.NoError(t, <-done)

		after := tree.Snapshot()
		assert.Equal(t, StateSucceeded, after.State)
		assert.False(t, after.EndTime.IsZero())
		require.NotNil(t, after.Meter)
		// Succeeded leaf normalizes Done and Total to max(Done, Total) and TotalExact = true.
		assert.Equal(t, Meter{Unit: UnitObjects, Done: 100, Total: 100, TotalExact: true}, *after.Meter)

		// When Done exceeds an approximate/racy Total, Succeeded preserves Done rather than shrinking it.
		delTask.done.Store(105)
		over := tree.Snapshot()
		require.NotNil(t, over.Meter)
		assert.Equal(t, Meter{Unit: UnitObjects, Done: 105, Total: 105, TotalExact: true}, *over.Meter)
	})

	t.Run("HeterogeneousUnits", func(t *testing.T) {
		bTask := &fakeMeteredTask{unit: UnitBytes}
		bTask.total.Store(1024)
		oTask := &fakeMeteredTask{unit: UnitObjects}
		oTask.total.Store(10)

		tree, err := NewTree(Parallel("mixed",
			Leaf("bytes", bTask),
			Leaf("objs", oTask),
		))
		require.NoError(t, err)
		// Children retain their individual meters, while mixed parent drops incompatible sum.
		snap := tree.Snapshot()
		assert.Nil(t, snap.Meter)
		require.NotNil(t, snap.Children[0].Meter)
		require.NotNil(t, snap.Children[1].Meter)
	})
}

func TestNodeLabels(t *testing.T) {
	t.Run("ProjectsLabelsAndIsolatesMutations", func(t *testing.T) {
		rootLabels := Labels{"source": "src_backup"}
		leafLabels := Labels{"phase": "copy"}

		tree, err := NewTree(
			Serial("dst_backup",
				Parallel("empty").WithLabels(Labels{"kind": "empty"}),
				noopLeaf("copy").WithLabels(leafLabels),
			).WithLabels(rootLabels),
		)
		require.NoError(t, err)

		// Mutating caller maps after build must not leak into the tree.
		rootLabels["source"] = "tampered"
		leafLabels["phase"] = "tampered"

		snap := tree.Snapshot()
		assert.Equal(t, Labels{"source": "src_backup"}, snap.Labels)
		require.Len(t, snap.Children, 2)
		assert.Equal(t, Labels{"kind": "empty"}, snap.Children[0].Labels)
		assert.Equal(t, Labels{"phase": "copy"}, snap.Children[1].Labels)

		// Mutating snapshot maps must not leak back into subsequent snapshots.
		snap.Labels["source"] = "mutated"
		snap.Children[1].Labels["phase"] = "mutated"

		again := tree.Snapshot()
		assert.Equal(t, Labels{"source": "src_backup"}, again.Labels)
		assert.Equal(t, Labels{"phase": "copy"}, again.Children[1].Labels)
	})
}

type describedTask struct {
	desc string
}

func (t *describedTask) Execute(context.Context) error { return nil }
func (t *describedTask) Describe() string              { return t.desc }

func TestSnapshotKindAndDescribe(t *testing.T) {
	t.Run("PopulatesKindAndStaticDescAcrossSubtree", func(t *testing.T) {
		d := &describedTask{desc: "prefix=root/b1/"}
		tree, err := NewTree(Serial("job",
			Parallel("empty").WithDesc("no-op"),
			Parallel("stage",
				Leaf("step-a", d),
				noopLeaf("step-b"),
			).WithDesc("workers=2"),
		).WithDesc("backup=b1"))
		require.NoError(t, err)

		// Mutating the underlying struct after Leaf construction must not
		// change the snapshot's captured description.
		d.desc = "mutated"

		snap := tree.Snapshot()
		assert.Equal(t, KindSerial, snap.Kind)
		assert.Equal(t, "backup=b1", snap.Desc)
		require.Len(t, snap.Children, 2)

		assert.Equal(t, KindParallel, snap.Children[0].Kind)
		assert.Equal(t, "no-op", snap.Children[0].Desc)

		stage := snap.Children[1]
		assert.Equal(t, KindParallel, stage.Kind)
		assert.Equal(t, "workers=2", stage.Desc)
		require.Len(t, stage.Children, 2)

		assert.Equal(t, KindLeaf, stage.Children[0].Kind)
		assert.Equal(t, "prefix=root/b1/", stage.Children[0].Desc)

		assert.Equal(t, KindLeaf, stage.Children[1].Kind)
		assert.Empty(t, stage.Children[1].Desc)
	})

	t.Run("KindAndRoleStrings", func(t *testing.T) {
		assert.Equal(t, "leaf", KindLeaf.String())
		assert.Equal(t, "serial", KindSerial.String())
		assert.Equal(t, "parallel", KindParallel.String())
		assert.Equal(t, "work", RoleWork.String())
		assert.Equal(t, "setup", RoleSetup.String())
		assert.Equal(t, "teardown", RoleTeardown.String())
	})
}

func TestSerialSetupTeardown(t *testing.T) {
	t.Run("RunsInOrderAndTagsRoles", func(t *testing.T) {
		var order []string
		rec := func(name string) *LeafNode {
			return LeafFunc(name, func(context.Context) error {
				order = append(order, name)
				return nil
			})
		}

		setups := []*LeafNode{rec("init-clients"), rec("pause-gc")}
		teardowns := []*LeafNode{rec("resume-gc"), rec("close-clients")}
		node := Serial("backup", rec("copy"), rec("write-meta")).
			WithSetup(setups...).
			WithTeardown(teardowns...)
		// Caller slice mutation after WithSetup/WithTeardown must not affect the tree.
		setups[0] = noopLeaf("tampered-setup")
		teardowns[0] = noopLeaf("tampered-teardown")

		tree, err := NewTree(node)
		require.NoError(t, err)

		require.NoError(t, tree.Run(context.Background()))
		assert.Equal(t, []string{"init-clients", "pause-gc", "copy", "write-meta", "resume-gc", "close-clients"}, order)

		snap := tree.Snapshot()
		assert.Equal(t, StateSucceeded, snap.State)
		require.Len(t, snap.Children, 6)
		assert.Equal(t, RoleSetup, snap.Children[0].Role)
		assert.Equal(t, RoleSetup, snap.Children[1].Role)
		assert.Equal(t, RoleWork, snap.Children[2].Role)
		assert.Equal(t, RoleWork, snap.Children[3].Role)
		assert.Equal(t, RoleTeardown, snap.Children[4].Role)
		assert.Equal(t, RoleTeardown, snap.Children[5].Role)
	})

	t.Run("BodyFailureRunsAllTeardownsAndJoinsErrorsInDeclarationOrder", func(t *testing.T) {
		bodyErr := errors.New("copy failed")
		tdErr := errors.New("resume gc failed")
		var order []string

		tree, err := NewTree(Serial("backup",
			LeafFunc("copy", func(context.Context) error {
				order = append(order, "copy")
				return bodyErr
			}),
			LeafFunc("write-meta", func(context.Context) error {
				order = append(order, "write-meta")
				return nil
			}),
		).WithSetup(
			LeafFunc("init", func(context.Context) error {
				order = append(order, "init")
				return nil
			}),
		).WithTeardown(
			LeafFunc("resume-gc", func(context.Context) error {
				order = append(order, "resume-gc")
				return tdErr
			}),
			LeafFunc("close-clients", func(context.Context) error {
				order = append(order, "close-clients")
				return nil
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, bodyErr)
		require.ErrorIs(t, err, tdErr)
		assert.Equal(t, "copy failed\nresume gc failed", err.Error())
		assert.Equal(t, []string{"init", "copy", "resume-gc", "close-clients"}, order)

		snap := tree.Snapshot()
		assert.Equal(t, StateFailed, snap.State)
		require.Len(t, snap.Children, 5)
		assert.Equal(t, StateSucceeded, snap.Children[0].State)
		assert.Equal(t, StateFailed, snap.Children[1].State)
		assert.Equal(t, StatePending, snap.Children[2].State)
		assert.Equal(t, StateFailed, snap.Children[3].State)
		assert.Equal(t, StateSucceeded, snap.Children[4].State)
	})

	t.Run("SetupFailureSkipsChildrenAndStillRunsTeardown", func(t *testing.T) {
		setupErr := errors.New("pause gc failed")
		var order []string

		tree, err := NewTree(Serial("backup",
			LeafFunc("work", func(context.Context) error {
				order = append(order, "work")
				return nil
			}),
		).WithSetup(
			LeafFunc("init", func(context.Context) error {
				order = append(order, "init")
				return nil
			}),
			LeafFunc("pause-gc", func(context.Context) error {
				order = append(order, "pause-gc")
				return setupErr
			}),
		).WithTeardown(
			LeafFunc("close", func(context.Context) error {
				order = append(order, "close")
				return nil
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, setupErr)
		assert.Equal(t, []string{"init", "pause-gc", "close"}, order)

		snap := tree.Snapshot()
		assert.Equal(t, StateFailed, snap.State)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, StateSucceeded, snap.Children[0].State)
		assert.Equal(t, StateFailed, snap.Children[1].State)
		assert.Equal(t, StatePending, snap.Children[2].State)
		assert.Equal(t, StateSucceeded, snap.Children[3].State)
	})

	t.Run("TeardownFailureFailsSerialAndCancelsParallelSibling", func(t *testing.T) {
		tdErr := errors.New("teardown boom")
		siblingEntered := make(chan struct{})

		tree, err := NewTree(Parallel("root",
			Serial("guarded",
				LeafFunc("work", func(context.Context) error {
					<-siblingEntered
					return nil
				}),
			).WithTeardown(
				LeafFunc("cleanup", func(context.Context) error { return tdErr }),
			),
			LeafFunc("sibling", func(ctx context.Context) error {
				close(siblingEntered)
				<-ctx.Done()
				return ctx.Err()
			}),
		))
		require.NoError(t, err)

		err = tree.Run(context.Background())
		require.ErrorIs(t, err, tdErr)
		assert.NotErrorIs(t, err, context.Canceled)

		snap := tree.Snapshot()
		assert.Equal(t, StateFailed, snap.State)
		assert.Equal(t, StateFailed, snap.Children[0].State)
		assert.Equal(t, StateCanceled, snap.Children[1].State)
	})

	t.Run("TeardownRunsWithNonCanceledContextOnMidRunCancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var teardownCtxErr error
		var teardownRan atomic.Bool

		tree, err := NewTree(Serial("job",
			LeafFunc("work-1", func(context.Context) error {
				cancel()
				return ctx.Err()
			}),
			noopLeaf("work-2"),
		).WithSetup(
			noopLeaf("init"),
		).WithTeardown(
			LeafFunc("cleanup", func(cleanupCtx context.Context) error {
				teardownRan.Store(true)
				teardownCtxErr = cleanupCtx.Err()
				return nil
			}),
		))
		require.NoError(t, err)

		err = tree.Run(ctx)
		require.ErrorIs(t, err, context.Canceled)
		assert.True(t, teardownRan.Load())
		assert.NoError(t, teardownCtxErr)

		snap := tree.Snapshot()
		assert.Equal(t, StateCanceled, snap.State)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, StateSucceeded, snap.Children[0].State)
		assert.Equal(t, StateCanceled, snap.Children[1].State)
		assert.Equal(t, StateCanceled, snap.Children[2].State)
		assert.Equal(t, StateSucceeded, snap.Children[3].State)
	})

	t.Run("PreCanceledContextSkipsSetupAndTeardown", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var called atomic.Bool
		tree, err := NewTree(Serial("job",
			LeafFunc("work", func(context.Context) error {
				called.Store(true)
				return nil
			}),
		).WithSetup(
			LeafFunc("init", func(context.Context) error {
				called.Store(true)
				return nil
			}),
		).WithTeardown(
			LeafFunc("cleanup", func(context.Context) error {
				called.Store(true)
				return nil
			}),
		))
		require.NoError(t, err)

		assert.ErrorIs(t, tree.Run(ctx), context.Canceled)
		assert.False(t, called.Load())

		snap := tree.Snapshot()
		assert.Equal(t, StateCanceled, snap.State)
		for _, child := range snap.Children {
			assert.Equal(t, StateCanceled, child.State)
		}
	})

	t.Run("RunningTeardownTakesPrecedenceOverFailedBodyInSnapshot", func(t *testing.T) {
		bodyErr := errors.New("body boom")
		teardownEntered := make(chan struct{})
		teardownGate := make(chan struct{})

		tree, err := NewTree(Serial("job",
			LeafFunc("work", func(context.Context) error { return bodyErr }),
		).WithTeardown(
			LeafFunc("cleanup", func(context.Context) error {
				close(teardownEntered)
				<-teardownGate
				return nil
			}),
		))
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() { done <- tree.Run(context.Background()) }()

		<-teardownEntered
		mid := tree.Snapshot()
		assert.Equal(t, StateRunning, mid.State)
		assert.True(t, mid.EndTime.IsZero())
		assert.Equal(t, StateFailed, mid.Children[0].State)
		assert.Equal(t, StateRunning, mid.Children[1].State)

		close(teardownGate)
		require.ErrorIs(t, <-done, bodyErr)

		after := tree.Snapshot()
		assert.Equal(t, StateFailed, after.State)
		assert.False(t, after.EndTime.IsZero())
		assert.ErrorIs(t, after.Error, bodyErr)
	})
}

func TestSnapshotPathAndPhaseInvariants(t *testing.T) {
	gate := make(chan struct{})
	running := make(chan struct{})
	mt := &fakeMeteredTask{
		unit: UnitObjects,
		fn: func(context.Context) error {
			close(running)
			<-gate
			return nil
		},
	}
	mt.done.Store(50)
	mt.total.Store(30) // Done > Total while !TotalExact must clamp Total upward to 50
	mt.phase.Store("listing objects")

	tree, err := NewTree(Serial("root",
		Parallel("group",
			Leaf("work", mt),
			noopLeaf("noop"),
		),
	))
	require.NoError(t, err)

	pre := tree.Snapshot()
	assert.Equal(t, "", pre.Path)
	assert.Equal(t, "group", pre.Children[0].Path)
	assert.Equal(t, "group/work", pre.Children[0].Children[0].Path)
	assert.Equal(t, "", pre.Children[0].Children[0].Meter.Phase)

	done := make(chan error, 1)
	go func() { done <- tree.Run(context.Background()) }()
	<-running

	mid := tree.Snapshot()
	workSnap := mid.Children[0].Children[0]
	require.NotNil(t, workSnap.Meter)
	assert.Equal(t, "listing objects", workSnap.Meter.Phase)
	assert.EqualValues(t, 50, workSnap.Meter.Done)
	assert.EqualValues(t, 50, workSnap.Meter.Total)
	require.NotNil(t, mid.Meter)
	assert.Equal(t, "", mid.Meter.Phase)

	close(gate)
	require.NoError(t, <-done)

	post := tree.Snapshot()
	assert.Equal(t, "", post.Children[0].Children[0].Meter.Phase)
}

type concurrencyTracker struct {
	active  atomic.Int64
	peak    atomic.Int64
	started atomic.Int64
}

func (c *concurrencyTracker) enter() func() {
	c.started.Add(1)
	cur := c.active.Add(1)
	for {
		prev := c.peak.Load()
		if cur <= prev || c.peak.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func() { c.active.Add(-1) }
}

func assertRunningAndPending(t *testing.T, children []NodeSnapshot, wantRunning, wantPending int) {
	t.Helper()
	var running, pending int
	for _, child := range children {
		switch child.State {
		case StateRunning:
			running++
		case StatePending:
			pending++
			assert.True(t, child.StartTime.IsZero())
		}
	}
	assert.Equal(t, wantRunning, running)
	assert.Equal(t, wantPending, pending)
}

func TestSemaphoreValidation(t *testing.T) {
	t.Run("AllowsValidHierarchyAndSiblingReuse", func(t *testing.T) {
		ddlSem := NewSem("ddl", 4, 1)
		dmlSem := NewSem("dml", 4, 1)
		importSem := NewSem("import", 8, 2)

		tree, err := NewTree(Parallel("root",
			Parallel("ddls", noopLeaf("a"), noopLeaf("b")).WithSem(ddlSem),
			Parallel("dmls",
				Serial("coll-1",
					noopLeaf("batch-1").WithSem(importSem),
					noopLeaf("batch-2").WithSem(importSem),
				),
				Serial("coll-2",
					noopLeaf("batch-1").WithSem(importSem),
				),
			).WithSem(dmlSem),
			Parallel("unbounded", noopLeaf("x")).WithSem(nil),
			noopLeaf("unbounded-leaf").WithSem(nil),
		))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))
	})

	t.Run("RejectsInvalidAndDeadlockProneTopologies", func(t *testing.T) {
		semRank1A := NewSem("rank1-a", 2, 1)
		semRank1B := NewSem("rank1-b", 2, 1)
		semRank2 := NewSem("rank2", 2, 2)
		zeroSem := &Sem{name: "raw", limit: 2, rank: 1}

		cases := []struct {
			name    string
			root    Node
			wantErr string
		}{
			{
				name:    "EmptyName",
				root:    Parallel("root", noopLeaf("a")).WithSem(NewSem("", 2, 1)),
				wantErr: `empty semaphore name at "root"`,
			},
			{
				name:    "NonPositiveLimit",
				root:    noopLeaf("a").WithSem(NewSem("dml", 0, 1)),
				wantErr: `invalid semaphore "dml" limit 0 at "a"`,
			},
			{
				name:    "UninitializedStruct",
				root:    Parallel("root", noopLeaf("a")).WithSem(zeroSem),
				wantErr: `invalid semaphore "raw" limit 2 at "root"`,
			},
			{
				name: "SelfReentryInSerialTeardown",
				root: Parallel("outer",
					Serial("s", noopLeaf("work")).WithTeardown(noopLeaf("td").WithSem(semRank1A)),
				).WithSem(semRank1A),
				wantErr: `semaphore "rank1-a" re-entered at "outer/s/td"`,
			},
			{
				name: "EqualRankNested",
				root: Parallel("outer",
					Parallel("inner", noopLeaf("a")).WithSem(semRank1B),
				).WithSem(semRank1A),
				wantErr: `semaphore "rank1-b" (rank 1) at "outer/inner" must outrank ancestor "rank1-a" (rank 1)`,
			},
			{
				name: "InvertedRankOnLeaf",
				root: Parallel("outer",
					noopLeaf("a").WithSem(semRank1A),
				).WithSem(semRank2),
				wantErr: `semaphore "rank1-a" (rank 1) at "outer/a" must outrank ancestor "rank2" (rank 2)`,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tree, err := NewTree(tc.root)
				assert.Nil(t, tree)
				require.Error(t, err)
				assert.ErrorContains(t, err, tc.wantErr)
			})
		}
	})
}

func TestSemaphoreExecution(t *testing.T) {
	t.Run("ParallelWithSemBoundsConcurrencyAndKeepsQueuedPending", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sem := NewSem("coll", 2, 1)
			var ct concurrencyTracker
			gate := make(chan struct{})

			children := make([]Node, 5)
			for i := range children {
				children[i] = LeafFunc(string(rune('a'+i)), func(context.Context) error {
					defer ct.enter()()
					<-gate
					return nil
				})
			}

			tree, err := NewTree(Parallel("all", children...).WithSem(sem))
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() { done <- tree.Run(context.Background()) }()

			synctest.Wait()
			assert.EqualValues(t, 2, ct.active.Load())
			mid := tree.Snapshot()
			assert.Equal(t, StateRunning, mid.State)
			assertRunningAndPending(t, mid.Children, 2, 3)

			close(gate)
			require.NoError(t, <-done)
			assert.EqualValues(t, 2, ct.peak.Load())
			assert.EqualValues(t, 5, ct.started.Load())
			assert.Equal(t, StateSucceeded, tree.Snapshot().State)
		})
	})

	t.Run("ParallelWithSemCancelsBlockedAcquireOnSiblingFailure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sem := NewSem("coll", 1, 1)
			boom := errors.New("coll-0 failed")
			failNow := make(chan struct{})
			var laterRan atomic.Bool

			tree, err := NewTree(Parallel("all",
				LeafFunc("c0", func(context.Context) error {
					<-failNow
					return boom
				}),
				LeafFunc("c1", func(context.Context) error {
					laterRan.Store(true)
					return nil
				}),
				LeafFunc("c2", func(context.Context) error {
					laterRan.Store(true)
					return nil
				}),
			).WithSem(sem))
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() { done <- tree.Run(context.Background()) }()

			// Wait until c0 holds the sole permit and the loop is blocked acquiring for c1.
			synctest.Wait()
			assertRunningAndPending(t, tree.Snapshot().Children, 1, 2)

			close(failNow)
			err = <-done
			require.ErrorIs(t, err, boom)
			assert.NotErrorIs(t, err, context.Canceled)
			assert.False(t, laterRan.Load())

			snap := tree.Snapshot()
			assert.Equal(t, StateFailed, snap.State)
			assert.Equal(t, StateFailed, snap.Children[0].State)
			assert.Equal(t, StateCanceled, snap.Children[1].State)
			assert.Equal(t, StateCanceled, snap.Children[2].State)
		})
	})

	t.Run("LeafWithSemBoundsConcurrencyAndCancelsQueuedLeaf", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sem := NewSem("import", 1, 2)
			var ct concurrencyTracker

			blockUntilCanceled := func(ctx context.Context) error {
				defer ct.enter()()
				<-ctx.Done()
				return ctx.Err()
			}

			tree, err := NewTree(Parallel("batches",
				LeafFunc("b0", blockUntilCanceled).WithSem(sem),
				LeafFunc("b1", blockUntilCanceled).WithSem(sem),
			))
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- tree.Run(ctx) }()

			synctest.Wait()
			assert.EqualValues(t, 1, ct.active.Load())
			assertRunningAndPending(t, tree.Snapshot().Children, 1, 1)

			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			assert.EqualValues(t, 1, ct.peak.Load())
			assert.EqualValues(t, 1, ct.started.Load())

			snap := tree.Snapshot()
			assert.Equal(t, StateCanceled, snap.State)
			assert.Equal(t, StateCanceled, snap.Children[0].State)
			assert.Equal(t, StateCanceled, snap.Children[1].State)
		})
	})

	t.Run("LeafWithSemRunsAllQueuedLeavesToCompletion", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sem := NewSem("import", 2, 2)
			var ct concurrencyTracker

			leaves := make([]Node, 6)
			for i := range leaves {
				leaves[i] = LeafFunc(string(rune('a'+i)), func(context.Context) error {
					defer ct.enter()()
					time.Sleep(10 * time.Millisecond)
					return nil
				}).WithSem(sem)
			}

			tree, err := NewTree(Parallel("batches", leaves...))
			require.NoError(t, err)
			require.NoError(t, tree.Run(context.Background()))
			assert.EqualValues(t, 6, ct.started.Load())
			assert.EqualValues(t, 2, ct.peak.Load())
		})
	})
}

func TestWithSlowSnapshot(t *testing.T) {
	mt := &fakeMeteredTask{unit: UnitBytes}
	tree, err := NewTree(Serial("backup",
		noopLeaf("db-meta"),
		Parallel("collections",
			Parallel("ddls", noopLeaf("coll-a-ddl")),
			Serial("data",
				noopLeaf("flush-all").WithSlow(),
				Parallel("dmls", Leaf("coll-a-dml", mt)),
			),
		),
	))
	require.NoError(t, err)

	snap := tree.Snapshot()
	assert.True(t, snap.Slow)
	assert.False(t, snap.Children[0].Slow) // db-meta (fast leaf)

	colls := snap.Children[1]
	assert.True(t, colls.Slow)
	assert.False(t, colls.Children[0].Slow)             // ddls (fast-only subtree)
	assert.False(t, colls.Children[0].Children[0].Slow) // coll-a-ddl

	data := colls.Children[1]
	assert.True(t, data.Slow)
	assert.True(t, data.Children[0].Slow)             // flush-all (WithSlow)
	assert.Nil(t, data.Children[0].Meter)             // unmetered slow leaf
	assert.True(t, data.Children[1].Slow)             // dmls
	assert.True(t, data.Children[1].Children[0].Slow) // coll-a-dml (Metered implies Slow)
	assert.NotNil(t, data.Children[1].Children[0].Meter)
}
