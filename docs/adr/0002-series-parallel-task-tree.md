# Series-Parallel Task Tree for Unified Execution, Progress, and Resume / 面向统一执行、进度与续传的串并联任务树设计

Status: proposed

**[English](#english) | [中文](#中文)**

---

<a id="english"></a>

## English

### 1. Context & Problem Statement

Today `milvus-backup` splits **task execution orchestration** and **task state/progress tracking** across two parallel structures that mirror each other by hand:

1. **Imperative execution with an opaque `Tasklet` primitive**: `core/tasklet/task.go` exposes only `Execute(ctx) error`. Ordering constraints—such as *"create collection DDL → import leveled segments per partition → import partition L0 → import collection-global L0"* in `core/restore/coll_plan.go`, or *"race all collection DDLs against `FlushAll → all collection DMLs`"* in `core/backup/coll_plan.go`—live inside procedural `Execute` methods and `errgroup` blocks, invisible outside the call stack.
2. **A bespoke mutable state tree in `internal/jobstate`**: `internal/jobstate/restore.go` and `internal/jobstate/backup.go` hardcode domain-specific structs (`DDL` half, `DML` half, `twoPCProgress`, `binlogImport`, `snapshotRestore`, nullable pointers for `meta_only` vs `snapshot`). Cross-collection steps have no node of their own: in `BulkFlush`, `flushAllTask` pre-marks every collection's DML half as `Flushing`, requiring `markUnstartedDMLFailed` to sweep and patch unstarted collections when the flush fails.
3. **Duplicated tree reconstruction for Resume**: Because the execution tree is not self-describing, `core/restore/resume.go` maintains a shadow `rebuild` / `bindBinlog` path that re-reads persisted `jobstate` slots and stitches them back onto newly constructed `Tasklet` values.

Every new execution shape (e.g., 2PC import, snapshot export/restore, secondary restore, resume) forces lockstep edits across four layers: execution tasks, `jobstate` structs, persistence schemas, and `core/apiv1` renderers.

**Key Architectural Insight**: Every concurrency and barrier topology in backup and restore is a **Series-Parallel Graph**. We do not need a general arbitrary-edge DAG engine; a static tree composed strictly of **`SerialNode` (sequential barrier)**, **`ParallelNode` (parallel fan-out/fan-in)**, and **`LeafNode` (self-managed atomic task)** unifies dependency scheduling, local retry, progress roll-up, and crash resume under one structure. Full words `Serial` and `Parallel` are used intentionally instead of `Seq`/`Par` abbreviations to avoid colliding with Milvus domain terms (`part` for Partition, `param` for Parameters).

### 2. Goals & Non-Goals

#### Goals
- **Single Source of Truth**: One static tree drives execution scheduling, progress/state reporting, and persistence/resume.
- **Barriers Without Special Primitives**: Express 1-to-N, N-to-1, and M-to-N barriers purely through child ordering inside `SerialNode`.
- **Autonomous Leaf Nodes**: Each `LeafNode` shell owns its lifecycle state machine, timestamps, and `RetryPolicy`, while slow quantifiable tasks implement a read-only `Metered` interface over their own atomic counters (and resumable tasks own their private idempotency checkpoint).
- **Stateless, Lock-Free Interior Nodes**: `SerialNode` and `ParallelNode` store no mutable state and hold no locks; aggregate state and progress are pure bottom-up functions over leaf snapshots.
- **Backward-Compatible `apiv1` Views**: `/get_backup`, `/get_restore` (`core/apiv1/render.go`), and CLI progress bars become read-only projections over labeled tree snapshots.

#### Non-Goals & Hard Constraints
- **No Runtime Dynamic Subtree Expansion**: The tree topology MUST be 100% constructed and frozen during the planning phase before execution starts. Mutating nodes or attaching subtrees at runtime is forbidden. An immutable topology guarantees lock-free structural traversal, deterministic `NodeID`s for resume, and build-time static validation of semaphore ordering.
- **No Arbitrary String-Edged DAG**: Dependencies are structural (`Serial` / `Parallel`), eliminating cycles and dangling references by construction.
- **No Untyped Data Bus (`map[string]any`)**: Narrow, typed collaborators (such as `metaBuilder`) and directional typed value slots (`task.NewSlot[T](name)` exposing `SlotWriter[T]` / `SlotReader[T]`) remain bound via Go struct fields at build time. The tree engine schedules lifecycles, not untyped payloads.

### 3. Core Model & Primitives

Once built, a task tree consists strictly of three immutable node kinds:

| Node Kind | Responsibility | Owns Mutable State? | Execution Semantics |
| :--- | :--- | :--- | :--- |
| **`SerialNode`** | Sequential composition & **barrier** | No (derived from children) | Runs `Children[0..N-1]` strictly in order; downstream children remain `Pending` until upstream `Succeeded` |
| **`ParallelNode`** | Parallel fan-out & join | No (derived from children) | Schedules all `Children` concurrently; cancels sibling context on the first terminal failure |
| **`LeafNode`** | Atomic business operation | **Yes** (atomic / narrow mutex) | No-op if already `Succeeded` → acquire semaphore → execute with self `RetryPolicy` → persist checkpoint |

#### Go Interface Sketch

```go
package tasktree

import (
	"context"
	"time"
)

// Node is the closed sum-type interface implemented by *SerialNode,
// *ParallelNode, and *LeafNode.
type Node interface {
	nodeName() string
}

// Labels attach read-only domain dimensions (e.g., {"coll": "db.orders", "phase": "dml"})
// used by apiv1 / CLI renderers to project per-collection views without coupling the engine.
type Labels map[string]string

// LeafTask is the single execution interface every business task implements
// (fast control-plane RPCs, slow indeterminate waits, and slow metered transfers alike).
type LeafTask interface {
	Execute(ctx context.Context) error
}

// WorkUnit names a real physical dimension of quantifiable work.
// The zero value is invalid and rejected by tasktree.New at build time;
// fast RPCs and unmetered waits carry no Meter rather than using a fake UnitNone sentinel.
type WorkUnit uint8

const (
	UnitBytes   WorkUnit = iota + 1 // Byte volume (binlog copy, import, migrate upload)
	UnitObjects                     // Object / file count (prefix delete, file-counted export)
)

// Meter is an immutable point-in-time reading of a task's quantifiable work.
type Meter struct {
	Unit       WorkUnit
	Done       int64
	Total      int64
	TotalExact bool // false while streaming discovery is still running or total is approximate (~N)
}

// Metered is an optional read-only capability implemented by slow tasks with quantifiable
// progress. Implementing Metered implicitly marks the enclosing LeafNode as Slow = true.
// tree.Snapshot() pulls Meter() lock-free while scanning leaves; no progress handle is
// pushed into Execute, retiring bespoke callbacks such as OnDeleted and TraceFn.
type Metered interface {
	Meter() Meter
}

// RetryPolicy is declared per leaf according to its failure semantics.
type RetryPolicy interface {
	ShouldRetry(attempt int, err error) bool
	Backoff(attempt int) time.Duration
}
```

#### Task Weight (`Fast` vs `Slow`) & Three Leaf Profiles

Task execution weight (`Fast` vs `Slow`) and measurement dimension (`WorkUnit`) are orthogonal and MUST NOT be conflated via a `UnitNone` enum value (for example, `FlushAll` is a minutes-long **slow** barrier even though it moves no bytes or objects through `milvus-backup`). Every leaf falls into one of three profiles:

| Leaf Profile | `Slow` | `Meter` in Snapshot | Typical Tasks | Execution & Rendering Semantics |
| :--- | :--- | :--- | :--- | :--- |
| **Fast (default `Leaf`)** | `false` | `nil` | `db-ddl`, `coll-ddl`, `rbac`, `write-meta`, `apply-volume` | Short RPCs; weighs `0` in progress when paired with slow tasks and spawns no progress bar; counted by leaf completion only in fast-only trees (`meta_only`) |
| **Slow Unmetered (`WithSlow()`)** | `true` | `nil` | `flush-all`, `flush-coll`, `coll-load` | Wall-clock time is spent waiting on remote state (`bool` poll); surfaces as an active slow stage / spinner with elapsed time, never a fake percentage |
| **Slow Metered (`Metered`)** | `true` (implied) | `*Meter` | `delete-prefix`, `coll-dml`, `import-batch`, `migrate-upload` | Pulls `{Unit, Done, Total, TotalExact}` via `task.Meter()`; drives progress bars, throughput rate, ETA, and unit-homogeneous parent roll-ups |

#### Builder DSL Example

```go
tree, err := tasktree.New(tasktree.Serial("restore",
	tasktree.Leaf("db-ddl", dbDDLTask, tasktree.WithRetry(rpcRetry)),
	tasktree.Parallel("collections",
		collNodes...,
	).WithSem(collSem),
))
```

### 4. Domain Topology Mapping

#### 4.1 Backup (`BulkFlush` Cluster Barrier vs `SerialFlush` Per-Collection Barrier)

In `BulkFlush`, `FlushAll` must gate every collection's DML data capture without blocking any collection's DDL metadata read. Because the topology is static, the plan lists databases and collections upfront and builds one fixed `coll-X-dml` (`Metered`) leaf per collection alongside the `flush-all` (`WithSlow()`) leaf; when `coll-X-dml` runs after `FlushAll`, it queries segment sizes, locks its internal atomic total (`TotalExact = true`), and updates its atomic copied-byte counter read by `coll-X-dml.Meter()` without altering the tree structure. Concurrency follows the existing three-tier hierarchy (`DMLSem -> SegSem -> CopySem`): the enclosing `all-dmls` (`ParallelNode`) acquires `DMLSem` (`sem:dml`) per active collection, while `SegSem` and `CopySem` are injected into `collDMLTask` as struct fields and acquired inside `coll-X-dml.Execute` per segment and file copy (never attached as `sem:copy` on the collection-level leaf):

```text
                           [SERIAL] backup-job
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
           db-meta            [PARALLEL]            [SERIAL]
                          (collection-phase)  (post-meta & write-meta)
                             ┌─────┴─────┐
                             ▼           ▼
                        [PARALLEL]   [SERIAL]  <── Barrier: flush-all must succeed before all-dmls
                        (all-ddls) (data-branch)
                        (sem:ddl)    ┌───┴────────┐
                          ┌──┴──┐    ▼            ▼
                          ▼     ▼ flush-all   [PARALLEL]
                       coll-A coll-B          (all-dmls)
                        -ddl   -ddl           (sem:dml)
                                                ┌──┴──┐
                                                ▼     ▼
                                             coll-A coll-B
                                              -dml   -dml
```

- **`SerialFlush`** simply moves `[SERIAL]` one level down into each collection's data branch: `[PARALLEL]( [SERIAL](flush-coll-A, coll-A-dml), [SERIAL](flush-coll-B, coll-B-dml) )`, so Collection A begins copying immediately after `flush-coll-A` without waiting for `flush-coll-B`.
- **`SkipFlush`** omits `flush-all` and places `all-dmls` directly alongside `all-ddls` under `collection-phase`.

#### 4.2 Restore (Three-Level Sequential Barriers & Future Global 2PC Barrier)

In binlog restore, every collection enforces three barriers: (1) collection DDL before partition imports, (2) leveled segments before partition L0 segments within each partition, and (3) all partitions before collection-global L0 segments:

```text
                              [SERIAL] restore-job
                            ┌─────┴─────────────┐
                            ▼                   ▼
                       restore-db          [PARALLEL] (collections, sem:coll)
                                          ┌─────┴─────┐
                                          ▼           ▼
                                      [SERIAL]    [SERIAL] (coll:db.users ...)
                                  (coll:db.orders)
                      ┌───────────────────┼───────────────────┐
                      ▼                   ▼                   ▼
                  coll-ddl           [PARALLEL]          [PARALLEL]
                 (Barrier 1)        (partitions)        (global-l0)
                                    ┌─────┴─────┐    (After Barrier 3)
                                    ▼           ▼            │
                                [SERIAL]    [SERIAL]         ▼
                                (part:p1)   (part:p2)  import-global-l0
                                ┌───┴──────┐            (sem:import)
                                ▼          ▼
                           [PARALLEL]  [PARALLEL]
                          (p1-leveled)  (p1-l0)
                             ┌──┴──┐       │
                             ▼     ▼       ▼
                          seg-0  seg-1  p1-l0-0
                       (Barrier 2, all leaves sem:import)
```

- **Zero-Engine-Change Extension for Restore-Level 2PC Commit Barrier**: As noted in `docs/adr/0001-restore-2pc-import-task-structure.md`, if a global visibility barrier across all jobs is needed later, it is simply a tree re-arrangement: `[SERIAL]( [PARALLEL](all stage+waitUncommitted leaves), [PARALLEL](all commitImport leaves) )`.

#### 4.3 Streaming Data-Plane Primitives (`Delete` & `Copy`): Two-Tier Concurrency and Pull `Metered` Reuse

Operations over `10^5+` storage objects—such as deleting a backup prefix (`DeletePrefixTask`) or copying binlogs (`CopyPrefixTask` / `CopyObjectsTask`)—MUST remain **a single `LeafNode`** rather than expanding one `LeafNode` per file:

1. **Seam Between Control-Plane Nodes and Data-Plane Streams**: Object keys under a prefix are unknown at build time (requiring streaming `NewObjectIter` discovery), and storage backends batch deletions differently (`1000`-key S3 `DeleteObjects`, `256`-key Azure Blob Batch, and runtime fallback to per-key `DeleteObject`). Expanding per-file nodes would break streaming list-while-deleting and pierce `internal/storage`'s batching abstraction.
2. **Struct-Injected Data-Plane Semaphores**: Tree-level `WithSem` controls concurrent sibling milestones, whereas per-request storage concurrency (`*semaphore.Weighted`) is injected directly into the task struct at construction time (e.g., `NewDeletePrefixTask` / `NewCopyPrefixTask`). Multi-leaf trees that clean or copy prefixes concurrently share one job-wide I/O semaphore pointer across leaves; on `batchDeleter` paths, `sem` gates each `DeleteObjects` RPC while keeping single-prefix batch loops sequential to avoid `1000 * concurrency` key-rate spikes (`503 SlowDown`).
3. **Callback-Free `Metered` Reuse Across Mounted and Internal Calls**: `DeletePrefixTask` maintains atomic `discovered`, `deleted`, and `listingDone` fields internally and implements `Metered` (`{Unit: UnitObjects, Done: deleted, Total: discovered, TotalExact: listingDone}`), eliminating `OnDeleted` (and `TraceFn` on copy tasks) as well as `jobstate.DeleteTracker`. When mounted as a `LeafNode` in `DeleteJob`, `tree.Snapshot()` scans its `Meter()`; when invoked directly as an internal cleanup helper inside `importTask.Cleanup`, it is not attached to any tree node, so `Snapshot()` never scans it and it cannot pollute the enclosing `importTask`'s byte meter.

### 5. Leaf Lifecycle, Retry, and Semaphore Discipline

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Succeeded : Hydrate (Resume from persisted Succeeded)
    Pending --> Running : Semaphore acquired
    Pending --> Canceled : Parent ctx canceled while queued
    Running --> Succeeded : Execute returns nil
    Running --> Retrying : Retryable error within budget
    Retrying --> Running : Backoff elapsed (task resets mutable counters on Execute entry)
    Retrying --> Canceled : Parent ctx canceled during backoff
    Running --> Failed : Non-retryable error or retries exhausted
    Running --> Canceled : Sibling failed and canceled parent ctx
```

1. **Unified `Succeeded` Semantics (No Separate `Skipped` State)**: `LeafState` contains exactly six states: `Pending`, `Running`, `Retrying`, `Succeeded`, `Failed`, and `Canceled`. During Resume, `Hydrate` restores previously completed leaves directly to `Succeeded` (setting a read-only `Hydrated: true` diagnostic attribute on the in-memory node). When `Run` visits a `Succeeded` leaf, it returns `nil` immediately as a pure no-op without mutating state or rewriting persistence, guaranteeing that repeated Resume cycles never overwrite persisted `Succeeded` records.
2. **Distinguishing `Failed` from `Canceled`**: When a leaf exhausts retries and transitions to `Failed`, its enclosing `ParallelNode` cancels `subCtx`. In-flight sibling leaves interrupted by `ctx.Err()` transition to **`Canceled`**, not `Failed`. Root-cause reporting surfaces `Failed` leaves directly instead of burying them under `context canceled` noise.
3. **Accurate `Pending` vs `Running`**: A leaf acquires its leaf-level semaphore *before* flipping from `Pending` to `Running`, so queued tasks are never misreported as actively executing.
4. **Self-Managed `Meter` Reset on Retry**: Because progress is pulled from `Metered.Meter()` rather than pushed into `LeafNode`, each `Metered` task resets its own mutable atomic counters at the beginning of `Execute(ctx)` (for example, `DeletePrefixTask` resets `discovered`, `deleted`, and `listingDone` to zero so retries never double-count dynamically discovered totals, whereas Restore's `importTask` resets `restored` bytes while preserving its immutable build-time batch `size`). A task resuming partial progress from a checkpoint sets its atomic `done` baseline from the loaded checkpoint at the start of `Execute`.
5. **Static Semaphore Hierarchy Verification**: Because the tree is immutable after construction, a build-time pass verifies that any nested semaphores along root-to-leaf paths strictly obey the top-down rank order (e.g., Restore's `collSem -> importSem`), while any finer-grained semaphores acquired inside a leaf's `Execute` (e.g., Backup's `SegSem -> CopySem` beneath `DMLSem`, with `DDLSem` orthogonal) sit strictly below the enclosing branch's rank, catching potential deadlocks before `Run` starts.
6. **Transient Resource Leases & Teardown Discipline (Go `defer` over Persisted Nodes)**: Ephemeral RAII pairs—such as client initialization/close, cluster-wide or collection-level `PauseGC` / `ResumeGC` leases (`core/backup/gc_controller.go`), and import staging directory cleanup—are **not** persistent milestones and MUST NOT be modeled as sibling `LeafNode`s inside a `SerialNode` (where an intermediate failure would skip teardown, and a persisted `Succeeded` state would skip re-acquiring the lease on Resume). In the initial design:
   - **Job-wide leases/connections** (e.g., cluster `PauseGC` / `ResumeGC`, `closeClients`) wrap `tree.Run(ctx)` in the outer job runner via Go `defer`, naturally re-acquiring on every Resume attempt.
   - **Leaf-local leases/cleanups** (e.g., `PauseCollectionGC` / `ResumeCollectionGC`, single-job `staging.Cleanup`) stay inside `LeafTask.Execute` via Go `defer`, keeping transient I/O retries (such as `storage.Copier` or RPC retries) *inside* the lease scope rather than bouncing the outer leaf across lease teardown/re-acquire.
   - **Detached Cleanup Context**: All teardown `defer` calls that perform RPC or storage I/O MUST derive a bounded cleanup context from `context.WithoutCancel(ctx)` (with a dedicated timeout) so sibling-triggered `ctx` cancellation does not abort cleanup requests.
   - **Future Evolution**: If cross-leaf subtree teardown is needed later (for example, aborting/cleaning staged resources across a split two-phase global barrier), a transient non-persisted `WithBracket(before, after)` hook can be attached to interior nodes without introducing a fourth persisted node kind.

### 6. Dual-Path Traversal: Execution (Write) & Snapshot (Read)

#### Execution Walk (Write Path)
- **`SerialNode`**: `for _, child := range n.Children { if err := Run(ctx, child); err != nil { return err } }`
- **`ParallelNode`**: `errgroup.WithContext(ctx)`, acquiring `n.Sem` (if configured) before spawning each child goroutine. After `g.Wait()`, returns the deterministic error aggregated over `Failed` children in declaration order (see below).
- **`LeafNode`**: Short-circuits as a no-op when `State == Succeeded`; otherwise acquires `n.Sem`, enters the `RetryPolicy` loop around `task.Execute(ctx)`, updates lifecycle state/timestamps, and notifies a single background coalescing persistence writer on discrete state transitions (high-frequency atomic `Meter` updates are in-memory only and never trigger persistence).

#### Lock-Free Snapshot Walk (Read Path)
`SerialNode` and `ParallelNode` hold no mutexes and no mutable fields. Calling `tree.Snapshot()` performs a lock-free post-order DFS over the immutable topology, reading each leaf's atomic snapshot and reducing bottom-up:

- **Derived State Priority (evaluated top-to-bottom)**:
  1. Any child `Failed` $\to$ **`Failed`**
  2. Else any child `Running` or `Retrying` $\to$ **`Running`**
  3. Else all children `Succeeded` $\to$ **`Succeeded`**
  4. Else any child `Canceled` $\to$ **`Canceled`**
  5. Else at least one child has left `Pending` (e.g., an earlier sibling `Succeeded` while a later sibling is still `Pending`) $\to$ **`Running`**
  6. Otherwise (all children `Pending`) $\to$ **`Pending`**
- **Deterministic `RootCauseError` Aggregation**: Both `Snapshot` and `ParallelNode` execution scan `Children[0..N-1]` in **static declaration order**, collect errors exclusively from children in `State == Failed` (ignoring `Canceled` siblings), and combine multiple concurrent `Failed` errors via `errors.Join`. Declaration-order scanning guarantees deterministic error output regardless of goroutine scheduling timing while preserving every genuine concurrent failure.
- **Derived `Meter` & `Fast`/`Slow` Roll-Up**:
  - When `Snapshot` visits a `LeafNode` whose task implements `Metered`, it reads `m := task.Meter()`; if `LeafNode.State == Succeeded` and `m.Total > 0`, `Snapshot` normalizes `m.Done = m.Total` and `m.TotalExact = true` (so Resume-hydrated `Succeeded` leaves whose `Execute` was skipped still report `100%`, and `Pending` leaves with build-time sizes such as Restore batches already contribute to collection denominators).
  - Interior nodes aggregate `Meter` across children with non-nil `Meter` sharing the same `WorkUnit`: `Done = sum(child.Done)`, `Total = sum(child.Total)`, and `TotalExact = all(child.TotalExact)`.
  - Fast leaves (`Slow == false, Meter == nil`) carry zero weight whenever any `Slow` leaf exists in the subtree; unmetered `Slow` leaves (`Slow == true, Meter == nil`, such as `flush-all`) surface active indeterminate slow phases while `Running`; fast-only trees (`meta_only`, where every leaf has `Slow == false`) project completion from `SucceededLeaves / TotalLeaves`.
- **`apiv1` Projection**: Grouping nodes by `Labels["coll"]` projects the exact `RestoreStatus` / `BackupStatus` views consumed by `core/apiv1/render.go`, while enabling a full tree dump for debugging.

### 7. Persistence & Crash Resume

1. **Deterministic Path `NodeID`s**: Assigned from the static tree path at build time (e.g., `restore/coll:db.orders/part:2026_q4/l0/batch:0`).
2. **Flat Persistence Schema**: Instead of nested domain-specific structs, persistence stores the resolved static `Plan` plus a flat map `map[NodeID]PersistedNodeState{State, Checkpoint, Error, UpdatedAt}`.
3. **Unified Build Path for Fresh Run and Resume**:
   - `tree, err := BuildRestoreTree(savedPlan)` (the exact same builder used on initial execution)
   - `Hydrate(tree, savedNodes)` (restores previously completed leaves directly to `Succeeded` with `Hydrated: true`, and preloads saved checkpoints into incomplete leaves)
   - `tree.Run(ctx)` (`Succeeded` subtrees short-circuit without touching persistence; incomplete leaves resume from their hydrated checkpoint, such as reusing an existing `milvus_job_id`).

### 8. Phased Migration Plan & Open Questions

1. **Phase 1 — `internal/tasktree` package**: Implement immutable `SerialNode`, `ParallelNode`, `LeafNode`, static semaphore rank validation, retry loop, lock-free `Snapshot`, and coalescing persistence hooks with comprehensive unit tests.
2. **Phase 2 — Migrate `core/restore`**: Replace `core/restore/coll_plan.go` and `core/restore/resume.go` (`rebuild`) with a single `BuildRestoreTree` builder, retiring `internal/jobstate/restore*.go` custom half-trackers.
3. **Phase 3 — Migrate `core/backup` (and remaining tasks)**: Express `BulkFlush` / `SerialFlush` / `SkipFlush` as tree builders, removing `markUnstartedDMLFailed` and retiring `core/tasklet`.

#### Open Questions
1. **Soft-Failure (`Warned`) Semantics**: For non-fatal side steps like `backupRPCChannelPOS`, should `LeafNode` support an explicit `Warned` terminal state so warnings are visible in tree snapshots without aborting `SerialNode`, or should soft failures remain encapsulated inside the leaf's `Execute` implementation?
2. **First Migration Target**: Start Phase 2 with `core/restore` (highest immediate payoff by eliminating `resume.go`'s parallel tree reconstruction) or `core/backup`?

---

<a id="中文"></a>

## 中文

### 1. 背景与痛点分析

在当前 `milvus-backup` 的实现中，**任务执行编排**与**任务状态/进度跟踪**分裂在两套彼此镜像但又各自维护的结构里：

1. **执行侧只有平面的 `Tasklet` 接口**：`core/tasklet/task.go` 仅定义了 `Execute(ctx) error`。诸如“先建表、再并发导各分区普通段、再导分区 L0、最后导全局 L0”（`core/restore/coll_plan.go`）或“所有表的 DDL 与 `FlushAll → 所有表的 DML` 分道并行”（`core/backup/coll_plan.go`）等依赖关系，全部硬编码在过程式代码与 `errgroup` 里，运行期外部不可见。
2. **状态侧长成了感知所有业务分支的大泥球**：`internal/jobstate/restore.go` 与 `internal/jobstate/backup.go` 硬编码了强耦合的业务状态结构（`DDL` 半区、`DML` 半区、`twoPCProgress`、`binlogImport`、`snapshotRestore` 等）。遇到跨表动作（如 `FlushAll`）时，因为没有独立的节点归属，`flushAllTask` 被迫先把所有表的 DML 涂成 `Flushing`，失败后再靠 `markUnstartedDMLFailed` 遍历回滚别人尚未启动的状态。
3. **断点续传（Resume）被迫双写组装逻辑**：由于执行树本身不可自描述，`core/restore/resume.go` 必须维护一套平行的 `rebuild` / `bindBinlog`，把持久化的状态槽重新手动“缝”回新拼装的 `Tasklet` 上。

每增加一种执行路径（如 2PC 导入、Snapshot 导出/恢复、Secondary 恢复、Resume），都必须同步修改执行流、`jobstate` 结构、持久化模型与 `core/apiv1` 渲染层 4 个地方。

**核心架构洞察**：Backup 和 Restore 的所有并发与屏障关系，在拓扑上全部属于**串并联图（Series-Parallel Graph）**。因此无需引入复杂的通用 DAG 工作流引擎，仅用一棵由 **`SerialNode`（串行屏障）+ `ParallelNode`（并行扇出/汇聚）+ `LeafNode`（自治原子任务）** 构成的静态树，即可将依赖编排、局部重试、进度汇总和断点续传收敛进同一个模型。命名上刻意采用完整单词 `Serial` 与 `Parallel` 而非 `Seq`/`Par` 缩写，避免在 Milvus 语境下与 `part`（Partition）或 `param` 产生混淆。

### 2. 设计目标与非目标

#### 设计目标（Goals）
- **单一事实来源（Single Source of Truth）**：同一棵树既是执行调度计划，也是进度查询与持久化的唯一载体。
- **屏障零特殊概念**：不引入专门的 Barrier 原语，统一用 `SerialNode` 的子节点先后顺序表达“一对多”、“多对一”和“多对多”屏障。
- **叶子节点高度自治**：`LeafNode` 外壳独立管理自身的生命周期状态机、起止时间与重试策略（`RetryPolicy`）；慢速可量化任务通过私有原子变量维护进度并实现只读 `Metered` 接口供快照扫描拉取（可续传任务独立持有幂等 Checkpoint）。
- **父节点无状态、零锁聚合**：`SerialNode` 与 `ParallelNode` 不持有互斥锁、不存冗余可变状态，任何时刻通过纯函数自底向上推导状态与进度。
- **向后兼容 `apiv1`**：现有的 `/get_backup`、`/get_restore`（`core/apiv1/render.go`）及 CLI 进度条无缝切换为对带标签树快照的只读投影。

#### 非目标与硬性约束（Non-Goals & Hard Constraints）
- **禁止运行期动态展开子树**：树拓扑必须在构建期（Plan 阶段）100% 静态定型并冻结，运行期严禁增删节点或动态挂载子树。不可变拓扑（Immutable Topology）保证了树结构遍历完全免锁、`NodeID` 绝对确定，并允许在任务启动前静态校验信号量获取层级以杜绝死锁。
- **不做任意连边的通用 DAG 引擎**：禁止基于字符串 ID 的任意连边，从结构上根除环路（Cycle）与悬空依赖。
- **不做无类型的跨节点传参总线**：禁止引入 `map[string]any` 上下文包；运行期跨串行屏障的值传递采用编译期强类型单对象槽位 `task.NewSlot[T](name)`（显式分离只写视图 `SlotWriter[T]` 与只读视图 `SlotReader[T]`），与 `metaBuilder` 等窄协作对象一并在建树期通过 Go 结构体字段静态绑定。

### 3. 核心抽象与原语

建树完成后，整棵树严格只包含以下 3 种节点：

| 节点类型 | 核心职责 | 是否持有可变状态 | 调度语义 |
| :--- | :--- | :--- | :--- |
| **`SerialNode`** | 串行组合与**屏障** | 否（由子节点实时推导） | 严格按 `Children[0..N-1]` 顺序执行；前序未 `Succeeded` 时后续节点保持 `Pending` |
| **`ParallelNode`** | 并行扇出与汇聚 | 否（由子节点实时推导） | 并发启动所有 `Children`；任一子树最终失败则取消其余在途兄弟的 `context` |
| **`LeafNode`** | 原子业务执行单元 | **是**（原子变量 / 细粒度锁） | 若已 `Succeeded` 无副作用直接返回 → 获取信号量 → 按自身 `RetryPolicy` 执行重试 → 落盘 Checkpoint |

*(核心 Go 接口定义、任务快慢与三类叶子形态表，以及 `tasktree.Serial` / `tasktree.Parallel` / `tasktree.Leaf` 构建示例见上方英文版第 3 节。)*

核心设计要点：
- **快慢属性（`Fast` vs `Slow`）与物理量纲（`WorkUnit`）彻底正交解耦**：废除 `UnitNone` 哨兵（`WorkUnit` 零值非法，建树期由 `tasktree.New` 直接拦截，只保留 `UnitBytes`、`UnitObjects` 等真实物理单位）。叶子明确分为三种形态：
  1. **快速任务（默认 `Leaf`）**：`Slow = false, Meter = nil`（如 `db-ddl`、`coll-ddl`、`rbac`、`write-meta`），仅执行几毫秒~秒级控制面 RPC；与慢任务共存时进度权重为 `0`、不弹独立进度条，仅在全快速任务树（如 `meta_only`）中按完成叶子数统计。
  2. **慢速无刻度任务（`WithSlow()`）**：`Slow = true, Meter = nil`（如 `flush-all`、`flush-coll`、`coll-load`），占用显著墙钟时间但远端仅返回 `bool` 状态；UI 渲染为活跃慢阶段（如 `flushing` + 已耗时），不造假百分比。
  3. **慢速有刻度任务（实现 `Metered`）**：天然隐含 `Slow = true, Meter != nil`（如 `delete-prefix`、`coll-dml`、`import-batch`、`migrate-upload`），暴露只读 `Meter() Meter`（含 `{Unit, Done, Total, TotalExact}`，其中 `TotalExact` 统一表达分母是否已锁定封口）。
- **执行签名纯粹统一，拉式（Pull）读取取代推式（Push）句柄与回调**：所有任务统一实现单一的 `Execute(ctx context.Context) error`，不向 `Execute` 传入进度写句柄；任务内部用私有 `atomic` 字段记账，`tree.Snapshot()` 扫叶子时无锁调用 `task.Meter()` 拉取读数，彻底淘汰 `OnDeleted`、`TraceFn` 等定制回调闭包，并保持与 `apiv1` 上层 `0..100` 百分比 `Progress` 命名的清晰隔离。

### 4. 典型业务拓扑映射

#### 4.1 Backup（集群级 `FlushAll` 屏障 vs 单表 `SerialFlush`）

在 `BulkFlush` 模式下，`FlushAll` 需要拦住所有表的 DML 数据拷贝，但不能拦任何表的 DDL 元数据读取。由于严禁运行期动态展开子树，Plan 阶段在列完 DB 与 Collection 后直接构建 `flush-all`（标记 `WithSlow()`）与每张表固定的 `coll-X-dml`（实现 `Metered`）叶子节点；待 `flush-all` 通过屏障解锁 `coll-X-dml` 后，`coll-X-dml` 在内部拉取 Segment 清单、锁定精确字节分母（`TotalExact = true`）并持续累加私有原子已拷贝字节数供 `Meter()` 拉取，树结构本身保持不变。信号量严格遵循现有三级层次（`DMLSem -> SegSem -> CopySem`）：表级并发由外层 `all-dmls` 节点持有的 `DMLSem`（`sem:dml`）控制，而 `SegSem` 与 `CopySem` 在建树期作为结构体字段注入 `collDMLTask`，并在 `coll-X-dml.Execute` 内部按 Segment 与文件拷贝逐层获取，绝不在表级叶子上直接绑定 `CopySem`：

```mermaid
flowchart TD
    Root["[SERIAL] backup-job"]
    DB["[LEAF] db-meta"]
    MainPar["[PARALLEL] collection-phase"]
    Post["[SERIAL] post-meta & write-meta"]

    Root --> DB
    Root --> MainPar
    Root --> Post

    DDLPar["[PARALLEL] all-ddls (sem:ddl)"]
    DataSeq["[SERIAL] data-branch (屏障所在)"]

    MainPar --> DDLPar
    MainPar --> DataSeq

    DDLA["[LEAF] coll-A-ddl (coll=A)"]
    DDLB["[LEAF] coll-B-ddl (coll=B)"]
    DDLPar --> DDLA
    DDLPar --> DDLB

    FlushAll["[LEAF] flush-all (1. 屏障前置)"]
    DMLPar["[PARALLEL] all-dmls (2. 屏障后解锁, sem:dml)"]
    DataSeq --> FlushAll
    DataSeq --> DMLPar

    DMLA["[LEAF] coll-A-dml (coll=A)"]
    DMLB["[LEAF] coll-B-dml (coll=B)"]
    DMLPar --> DMLA
    DMLPar --> DMLB
```

- **`SerialFlush`（单表各自 Flush）**：只需把 `[SERIAL]` 往下移一层到单表数据分支内：`[PARALLEL]( [SERIAL](flush-coll-A, coll-A-dml), [SERIAL](flush-coll-B, coll-B-dml) )`，A 表 Flush 完立即开始拷贝，无需等待 B 表。
- **`SkipFlush`**：去掉 `flush-all`，让 `all-dmls` 直接挂在 `collection-phase` 下与 `all-ddls` 并行。

#### 4.2 Restore（单表三级串行屏障与未来 2PC 全局屏障扩展）

Binlog Restore 单表内的三道屏障——① 建表 DDL → ② 分区并发导入（分区内普通段先于分区 L0）→ ③ 表级 Global L0——完全由嵌套的 `SERIAL` 与 `PARALLEL` 自然表达：

```mermaid
flowchart TD
    Job["[SERIAL] restore-job"]
    DB["[LEAF] restore-db"]
    Colls["[PARALLEL] collections (sem:coll)"]

    Job --> DB
    Job --> Colls

    CollA["[SERIAL] coll:db.orders (coll=db.orders)"]
    CollB["[SERIAL] coll:db.users (coll=db.users)"]
    Colls --> CollA
    Colls --> CollB

    CollADDL["[LEAF] 1. coll-ddl (屏障1: 表就绪)"]
    PartsPar["[PARALLEL] 2. partitions"]
    GlobalL0["[PARALLEL] 3. global-l0 (屏障3后解锁)"]

    CollA --> CollADDL
    CollA --> PartsPar
    CollA --> GlobalL0

    Part1["[SERIAL] part:p1"]
    Part2["[SERIAL] part:p2"]
    PartsPar --> Part1
    PartsPar --> Part2

    P1Leveled["[PARALLEL] p1-leveled (屏障2前置)"]
    P1L0["[PARALLEL] p1-l0 (屏障2后解锁)"]
    Part1 --> P1Leveled
    Part1 --> P1L0

    B1["[LEAF] seg-0 (sem:import)"]
    B2["[LEAF] seg-1 (sem:import)"]
    L01["[LEAF] p1-l0-0 (sem:import)"]
    GL01["[LEAF] import-global-l0 (sem:import)"]

    P1Leveled --> B1
    P1Leveled --> B2
    P1L0 --> L01
    GlobalL0 --> GL01
```

- **未来无缝扩展 Restore 级全局 2PC 提交屏障**：对应 `docs/adr/0001-restore-2pc-import-task-structure.md` 中延后的全局可见性屏障，未来无需改动引擎，只需把树重组为 `[SERIAL]( [PARALLEL](所有批次 Prepare 至 Uncommitted), [PARALLEL](所有批次幂等 CommitImport) )` 即可。

#### 4.3 流式数据面原语（`Delete` 与 `Copy`）：两层并发边界与拉式 `Metered` 零污染复用

针对单个前缀下 `10^5+` 对象的流式操作——例如删除备份目录（`DeletePrefixTask`）或拷贝文件（`CopyPrefixTask` / `CopyObjectsTask`）——**必须保持为单个 `LeafNode`**，严禁按每个文件展开为十万个树叶子：

1. **控制面树节点与数据面流式扫描的边界（Seam）**：前缀下的全量对象 key 在建树期尚不存在（需运行期通过 `NewObjectIter` 流式发现），且不同存储后端的删除粒度截然不同（S3 单次 `DeleteObjects` 批量删 1000 个 key、Azure 批量删 256 个 key、不支持批量时运行期动态降级为逐 key `DeleteObject`）。按文件建树节点既会破坏边列边删的流式流水线，也会击穿 `internal/storage` 的批量抽象。
2. **结构体构造注入的数据面 I/O 信号量**：树级 `WithSem` 负责控制兄弟业务节点的并发度；而叶子内部的存储请求并发度（`*semaphore.Weighted`）在建树构造任务结构体时直接作为字段注入（如 `NewDeletePrefixTask` / `NewCopyPrefixTask`）。多叶子并发删/拷场景（如 Restore 多个导入叶子收尾并发清理临时目录）只需在 Job 顶层创建并注入**同一个 I/O 信号量指针**即可卡死全局存储并发；且在 `batchDeleter` 批量路径上，`sem` 仅对每次 `DeleteObjects` RPC 拿放 1 个槽位而保持单前缀内串行发批，避免并发扇出千级大包打爆 S3 单前缀 `3500 DELETE/s` 限流引发 `503 SlowDown`。
3. **无回调 `Metered` 在“挂载上树”与“内部调用”间的零污染复用**：`DeletePrefixTask` 内部通过私有 `atomic` 维护 `discovered`、`deleted`、`listingDone` 并实现 `Metered`（返回 `{Unit: UnitObjects, Done: deleted, Total: discovered, TotalExact: listingDone}`），直接取代 `OnDeleted` 回调与 `jobstate.DeleteTracker`。当它在 `DeleteJob` 中作为 `LeafNode` 挂载上树时，`tree.Snapshot()` 扫叶子自动拉取其删除进度；当它在 Restore `importTask.Cleanup` 内部作为子步骤直接调用 `Execute(ctx)` 时，因未挂载到任何树节点上，`Snapshot()` 不会扫描它，天然不会污染外层 `importTask` 的字节进度。

### 5. 叶子生命周期、自治重试与限流纪律

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Succeeded : Hydrate (Resume 恢复已持久化的 Succeeded)
    Pending --> Running : 获取信号量成功
    Pending --> Canceled : 排队等信号量时父级 ctx 已取消
    Running --> Succeeded : Execute 返回 nil
    Running --> Retrying : 可重试错误且未超上限
    Retrying --> Running : Backoff 到期重入 (任务 Execute 入口自重置可变计数)
    Retrying --> Canceled : Backoff 期间父级 ctx 取消
    Running --> Failed : 不可重试错误 或 重试耗尽
    Running --> Canceled : 兄弟节点失败触发父级 ctx 取消
```

1. **统一 `Succeeded` 语义（不引入独立的 `Skipped` 状态）**：`LeafState` 严格只包含 6 种状态：`Pending`、`Running`、`Retrying`、`Succeeded`、`Failed`、`Canceled`。Resume 启动前，`Hydrate` 将上次已完成的叶子直接恢复为 `Succeeded`（仅在内存快照上附带只读诊断标记 `Hydrated: true`）。`Run` 遇到 `Succeeded` 叶子时作为纯空操作（no-op）直接返回 `nil`，不修改状态也不重写持久化记录，从而保证多次 Resume 绝不会破坏持久态中的 `Succeeded`。
2. **严格区分 `Failed`（罪魁祸首）与 `Canceled`（连带取消）**：当某个叶子重试耗尽进入 `Failed` 后，外层 `ParallelNode` 取消 `subCtx`。其余在途兄弟节点因收到 `ctx.Err()` 退出时标记为 **`Canceled`** 而非 `Failed`。排障与上报错误时直接提取树上 `Failed` 叶子的错误，彻底告别满屏 `context canceled` 掩盖第一现场的问题。
3. **排队态不虚标 `Running`**：叶子在获取自身信号量（`Sem.Acquire`）阻塞期间保持 `Pending`，拿到并发槽位真正开始执行后才切换为 `Running`。
4. **重试进度由任务自治重置**：由于进度改为从 `Metered.Meter()` 无锁拉取而非推入 `LeafNode` 外壳，每次进入重试时由任务在 `Execute(ctx)` 入口自行重置可变原子计数（例如 `DeletePrefixTask` 将 `discovered`、`deleted`、`listingDone` 全部归零，防止重扫导致动态分母翻倍；而 Restore 的 `importTask` 仅归零 `restored` 已恢复字节数，保留建树期传入的不可变批次 `size`）。若任务基于 Checkpoint 从半途接管进度，在 `Execute` 开头从检查点恢复自身原子基线即可。
5. **构建期静态信号量死锁检查**：得益于树拓扑静态不可变，建树完成时即可对所有“根 → 叶”路径做一次静态扫描，校验树上嵌套信号量严格遵守自顶向下的层级顺序（如 Restore 的 `collSem -> importSem`），同时确保叶子 `Execute` 内部获取的细粒度信号量（如 Backup 在 `DMLSem` 分支内部获取的 `SegSem -> CopySem`，`DDLSem` 独立正交）严格低于外层分支层级，在开跑前拦截死锁隐患。
6. **瞬态资源租约与清理纪律（采用 Go `defer`，不建模为持久化树节点）**：诸如客户端连接开关、集群级或表级 `PauseGC` / `ResumeGC` 租约续期（`core/backup/gc_controller.go`）以及导入临时目录清理等成对 RAII 操作，本质是**与单次运行绑定的瞬态资源守卫**而非一次性持久化里程碑，严禁拆成两个 `LeafNode` 塞进 `SerialNode`（否则中间步骤失败会跳过清理，且 Resume 时会把已持久化的 `PauseGC` 当成已完成步骤跳过，导致续跑裸奔）。首版遵循 YAGNI 原则直接复用 Go 词法作用域：
   - **整作业级租约/连接**（如集群级 `PauseGC` / `ResumeGC`、`closeClients`）：保留在 `tree.Run(ctx)` 外层的启动器中通过 Go `defer` 包裹，首次运行与每次 Resume 均自然重拿租约、退出必释放。
   - **单叶子级租约/清理**（如表级 `PauseCollectionGC` / `ResumeCollectionGC`、单任务 `staging.Cleanup`）：保留在 `LeafTask.Execute` 内部通过 Go `defer` 管理，并将细粒度瞬态网络重试（如 `storage.Copier` 与单次 RPC 重试）留在租约作用域内层，不在租约外层做整表退避重入。
   - **独立的清理上下文（Detached Cleanup Context）**：所有需要发 RPC 或操作存储的 `defer` 清理函数，必须使用基于 `context.WithoutCancel(ctx)` 派生并附带独立超时的 `cleanupCtx`，防止因兄弟节点失败取消父 `ctx` 而导致清理请求发不出去。
   - **未来按需演进路径**：待后续真正出现跨多个叶子的子树级清理需求（如将全局 2PC Barrier 拆分为独立的 Prepare 与 Commit 子树）时，再按需为节点扩展不入持久态的瞬态 `WithBracket(before, after)` 钩子，无需引入第四种持久化节点类型。

### 6. 双通道遍历：执行（写）与无锁快照（读）

#### 执行遍历（写通道）
- **`SerialNode`**：`for _, child := range n.Children { if err := Run(ctx, child); err != nil { return err } }`
- **`ParallelNode`**：`errgroup.WithContext(ctx)`，在派生子协程前按需获取 `n.Sem`；`g.Wait()` 结束后按子节点声明顺序聚合返回所有 `Failed` 子节点的确定性错误（见下文）。
- **`LeafNode`**：若 `State == Succeeded` 无副作用直接短路返回；否则获取 `n.Sem`，围绕 `task.Execute(ctx)` 进入 `RetryPolicy` 循环，更新生命周期状态/时间戳，并在离散状态跃迁时通过非阻塞通知交由后台单协程合并刷盘器（Coalescing Persistence Writer）落盘（高频的 `Meter` 原子计数仅驻留内存供实时 `Snapshot` 拉取，绝不触发落盘）。

#### 无锁快照（读通道）
`SerialNode` 与 `ParallelNode` 零锁、零可变字段。调用 `tree.Snapshot()` 时对不可变树做无锁后序 DFS，读取各叶子的原子快照并自底向上归约：

- **派生状态优先级（自上而下依次匹配）**：
  1. 任一子节点为 `Failed` $\to$ **`Failed`**
  2. 否则任一子节点为 `Running` 或 `Retrying` $\to$ **`Running`**
  3. 否则全部子节点均为 `Succeeded` $\to$ **`Succeeded`**
  4. 否则任一子节点为 `Canceled` $\to$ **`Canceled`**
  5. 否则至少有一个子节点已离开 `Pending`（例如前序兄弟已 `Succeeded`、后序兄弟仍在 `Pending`） $\to$ **`Running`**
  6. 其余情况（全部子节点均为 `Pending`） $\to$ **`Pending`**
- **确定性的 `RootCauseError` 聚合规则**：无论是 `Snapshot` 还是 `ParallelNode` 的返回错误，均严格按 **`Children[0..N-1]` 的静态声明顺序**扫描子节点，仅收集 `State == Failed` 子节点的错误（完全忽略被动 `Canceled` 的兄弟节点），并在存在多个并发真失败时通过 `errors.Join` 合并。按静态声明顺序收集消除了协程调度时序带来的随机性，同时保留所有真实的并发根因错误。
- **派生 `Meter` 与快慢任务聚合规则**：
  - `Snapshot` 扫描到实现了 `Metered` 的 `LeafNode` 时调用 `m := task.Meter()`；若 `LeafNode.State == Succeeded` 且 `m.Total > 0`，快照统一归齐 `m.Done = m.Total, m.TotalExact = true`（保证 Resume 跳过 `Execute` 的已完成节点仍汇报 `100%`，同时 Restore 中尚在 `Pending` 排队的批次叶子也能在建树后立即贡献准确的整表分母）。
  - 父节点对携带非空 `Meter` 且 `WorkUnit` 相同的子节点汇总：`Done = sum(child.Done)`、`Total = sum(child.Total)`、`TotalExact = all(child.TotalExact)`。
  - 当子树内存在 `Slow` 节点时，快速叶子（`Slow == false, Meter == nil`）权重为 `0`；正在运行的慢速无刻度叶子（`Slow == true, Meter == nil`，如 `flush-all`）向上暴露活跃慢阶段状态；当整棵树仅包含快速叶子（如 `meta_only`）时，直接按 `SucceededLeaves / TotalLeaves` 投影完成度。
- **`apiv1` 兼容投影**：按节点上的 `Labels["coll"]` 归组即可投影出现有 `core/apiv1/render.go` 所需的单表状态与百分比进度，同时可低成本输出完整的树形诊断视图。

### 7. 持久化与断点续传（Resume）

1. **确定性路径 `NodeID`**：建树时按静态层级生成唯一路径（如 `restore/coll:db.orders/part:2026_q4/l0/batch:0`）。
2. **扁平化状态存储**：持久化仅保存解析后的静态 `Plan` 以及一张扁平映射表 `map[NodeID]PersistedNodeState{State, Checkpoint, Error, UpdatedAt}`，不再维护深层嵌套的定制持久化结构。
3. **首次运行与 Resume 共用同一建树逻辑**：
   - 调用**同一个建树函数** `tree, err := BuildRestoreTree(savedPlan)`；
   - `Hydrate(tree, savedNodes)` 按 `NodeID` 将上次已完成的叶子直接恢复为 `Succeeded`（附带内存标记 `Hydrated: true`），并将未完成叶子的私有 `Checkpoint`（例如上次已提交的 `milvus_job_id`）预加载进对应节点；
   - 调用 `tree.Run(ctx)`：`Succeeded` 子树无副作用直接短路，未完成叶子基于已注入的检查点原地续跑，彻底消除 `core/restore/resume.go` 中的平行 `rebuild` 代码。

### 8. 渐进式演进路线与待定决策

1. **Phase 1 — 沉淀 `internal/tasktree` 核心包**：实现不可变 `SerialNode` / `ParallelNode` / `LeafNode`、静态信号量层级校验、重试循环、无锁 `Snapshot` 与合并持久化钩子，配齐单元测试。
2. **Phase 2 — 迁移 `core/restore`**：用统一的 `BuildRestoreTree` 同时驱动首次执行与 `Resume`，下线 `core/restore/resume.go` 的平行组装逻辑与 `internal/jobstate/restore*.go` 的定制半区状态。
3. **Phase 3 — 迁移 `core/backup` 等其余任务**：将 `BulkFlush` / `SerialFlush` / `SkipFlush` 表达为树拼装策略，删除 `markUnstartedDMLFailed` 等跨节点手工状态修补，最终退役 `core/tasklet`。

#### 待定决策（Open Questions）
1. **软失败（`Warned`）状态语义**：对于 `backupRPCChannelPOS` 这类“失败仅告警、不阻断后续备份”的步骤，是在引擎层支持显式的 `Warned` 终态（在树快照中可见但不中断 `SerialNode`），还是保持引擎只认成功/失败、由业务 `Execute` 内部吞掉错误并打日志？
2. **首个迁移切入点**：Phase 2 优先切入 `core/restore`（直接消除 `resume.go` 双写组装，收益最集中）还是 `core/backup`？
