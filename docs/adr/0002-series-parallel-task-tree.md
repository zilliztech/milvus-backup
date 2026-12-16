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
- **Autonomous Leaf Nodes**: Each `LeafNode` owns its state machine, `RetryPolicy`, work counter (`done / total`), and private idempotency checkpoint.
- **Stateless, Lock-Free Interior Nodes**: `SerialNode` and `ParallelNode` store no mutable state and hold no locks; aggregate state and progress are pure bottom-up functions over leaf snapshots.
- **Backward-Compatible `apiv1` Views**: `/get_backup`, `/get_restore` (`core/apiv1/render.go`), and CLI progress bars become read-only projections over labeled tree snapshots.

#### Non-Goals & Hard Constraints
- **No Runtime Dynamic Subtree Expansion**: The tree topology MUST be 100% constructed and frozen during the planning phase before execution starts. Mutating nodes or attaching subtrees at runtime is forbidden. An immutable topology guarantees lock-free structural traversal, deterministic `NodeID`s for resume, and build-time static validation of semaphore ordering.
- **No Arbitrary String-Edged DAG**: Dependencies are structural (`Serial` / `Parallel`), eliminating cycles and dangling references by construction.
- **No Untyped Data Bus (`map[string]any`)**: Narrow, typed collaborators (such as `metaBuilder`) remain bound via Go struct fields at build time. The tree engine schedules lifecycles, not untyped payloads.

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

// Node is the closed sum-type interface implemented by SerialNode, ParallelNode, and LeafNode.
type Node interface {
	ID() string
	Labels() Labels
	isNode()
}

// Labels attach read-only domain dimensions (e.g., {"coll": "db.orders", "phase": "dml"})
// used by apiv1 / CLI renderers to project per-collection views without coupling the engine.
type Labels map[string]string

// WorkUnit prevents summing incompatible progress dimensions (e.g., bytes vs file counts).
type WorkUnit uint8

const (
	UnitNone  WorkUnit = iota // Control-plane RPCs (DDL, Flush, WriteMeta)
	UnitBytes                 // Binlog copy / import byte volume
	UnitFiles                 // Snapshot export file count
)

// LeafTask is the single interface business tasks implement (replaces tasklet.Tasklet).
type LeafTask interface {
	Execute(ctx context.Context, nc NodeContext) error
}

// NodeContext scopes state mutations strictly to the executing LeafNode.
type NodeContext interface {
	SetTotal(total int64)
	AddDone(delta int64)
	SetDone(done int64)

	// LoadCheckpoint and SaveCheckpoint persist leaf-local idempotency tokens
	// (such as a submitted Milvus import jobID).
	LoadCheckpoint(dst any) (found bool, err error)
	SaveCheckpoint(src any) error
}

// RetryPolicy is declared per leaf according to its failure semantics.
type RetryPolicy interface {
	ShouldRetry(attempt int, err error) bool
	Backoff(attempt int) time.Duration
}
```

#### Builder DSL Example

```go
tree := tasktree.Serial("restore",
	tasktree.Leaf("db-ddl", dbDDLTask, tasktree.WithRetry(rpcRetry)),
	tasktree.Parallel("collections",
		collNodes...,
	).WithSem(collSem),
)
```

### 4. Domain Topology Mapping

#### 4.1 Backup (`BulkFlush` Cluster Barrier vs `SerialFlush` Per-Collection Barrier)

In `BulkFlush`, `FlushAll` must gate every collection's DML data capture without blocking any collection's DDL metadata read. Because the topology is static, the plan lists databases and collections upfront and builds one fixed `coll-X-dml` leaf per collection; when `coll-X-dml` runs after `FlushAll`, it queries segment sizes and reports `nc.SetTotal(bytes)` / `nc.AddDone(bytes)` dynamically without altering the tree structure. Concurrency follows the existing three-tier hierarchy (`DMLSem -> SegSem -> CopySem`): the enclosing `all-dmls` (`ParallelNode`) acquires `DMLSem` (`sem:dml`) per active collection, while `SegSem` and `CopySem` are acquired inside `coll-X-dml.Execute` per segment and file copy (never attached as `sem:copy` on the collection-level leaf):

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

### 5. Leaf Lifecycle, Retry, and Semaphore Discipline

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Succeeded : Hydrate (Resume from persisted Succeeded)
    Pending --> Running : Semaphore acquired
    Pending --> Canceled : Parent ctx canceled while queued
    Running --> Succeeded : Execute returns nil
    Running --> Retrying : Retryable error within budget
    Retrying --> Running : Backoff elapsed (engine resets Done = 0)
    Retrying --> Canceled : Parent ctx canceled during backoff
    Running --> Failed : Non-retryable error or retries exhausted
    Running --> Canceled : Sibling failed and canceled parent ctx
```

1. **Unified `Succeeded` Semantics (No Separate `Skipped` State)**: `LeafState` contains exactly six states: `Pending`, `Running`, `Retrying`, `Succeeded`, `Failed`, and `Canceled`. During Resume, `Hydrate` restores previously completed leaves directly to `Succeeded` (setting a read-only `Hydrated: true` diagnostic attribute on the in-memory node). When `Run` visits a `Succeeded` leaf, it returns `nil` immediately as a pure no-op without mutating state or rewriting persistence, guaranteeing that repeated Resume cycles never overwrite persisted `Succeeded` records.
2. **Distinguishing `Failed` from `Canceled`**: When a leaf exhausts retries and transitions to `Failed`, its enclosing `ParallelNode` cancels `subCtx`. In-flight sibling leaves interrupted by `ctx.Err()` transition to **`Canceled`**, not `Failed`. Root-cause reporting surfaces `Failed` leaves directly instead of burying them under `context canceled` noise.
3. **Accurate `Pending` vs `Running`**: A leaf acquires its leaf-level semaphore *before* flipping from `Pending` to `Running`, so queued tasks are never misreported as actively executing.
4. **Automatic `Done = 0` Progress Reset on Retry**: Before transitioning from `Retrying` back to `Running` for the next attempt, the `LeafNode` shell automatically resets `Done = 0` (preserving `Total`), preventing incremental `AddDone(delta)` calls from accumulating past `Total` across retries. A task that resumes partial progress from a checkpoint (e.g., skipping already-copied objects or re-attaching to an existing Milvus import job) sets its baseline explicitly via `nc.SetDone(offset)` at the beginning of `Execute`.
5. **Static Semaphore Hierarchy Verification**: Because the tree is immutable after construction, a build-time pass verifies that any nested semaphores along root-to-leaf paths strictly obey the top-down rank order (e.g., Restore's `collSem -> importSem`), while any finer-grained semaphores acquired inside a leaf's `Execute` (e.g., Backup's `SegSem -> CopySem` beneath `DMLSem`, with `DDLSem` orthogonal) sit strictly below the enclosing branch's rank, catching potential deadlocks before `Run` starts.
6. **Transient Resource Leases & Teardown Discipline (Go `defer` over Persisted Nodes)**: Ephemeral RAII pairs—such as client initialization/close, cluster-wide or collection-level `PauseGC` / `ResumeGC` leases (`core/backup/gc_controller.go`), and import staging directory cleanup—are **not** persistent milestones and MUST NOT be modeled as sibling `LeafNode`s inside a `SerialNode` (where an intermediate failure would skip teardown, and a persisted `Succeeded` state would skip re-acquiring the lease on Resume). In the initial design:
   - **Job-wide leases/connections** (e.g., cluster `PauseGC` / `ResumeGC`, `closeClients`) wrap `tasktree.Run(ctx, root)` in the outer job runner via Go `defer`, naturally re-acquiring on every Resume attempt.
   - **Leaf-local leases/cleanups** (e.g., `PauseCollectionGC` / `ResumeCollectionGC`, single-job `staging.Cleanup`) stay inside `LeafTask.Execute` via Go `defer`, keeping transient I/O retries (such as `storage.Copier` or RPC retries) *inside* the lease scope rather than bouncing the outer leaf across lease teardown/re-acquire.
   - **Detached Cleanup Context**: All teardown `defer` calls that perform RPC or storage I/O MUST derive a bounded cleanup context from `context.WithoutCancel(ctx)` (with a dedicated timeout) so sibling-triggered `ctx` cancellation does not abort cleanup requests.
   - **Future Evolution**: If cross-leaf subtree teardown is needed later (for example, aborting/cleaning staged resources across a split two-phase global barrier), a transient non-persisted `WithBracket(before, after)` hook can be attached to interior nodes without introducing a fourth persisted node kind.

### 6. Dual-Path Traversal: Execution (Write) & Snapshot (Read)

#### Execution Walk (Write Path)
- **`SerialNode`**: `for _, child := range n.Children { if err := Run(ctx, child); err != nil { return err } }`
- **`ParallelNode`**: `errgroup.WithContext(ctx)`, acquiring `n.Sem` (if configured) before spawning each child goroutine. After `g.Wait()`, returns the deterministic error aggregated over `Failed` children in declaration order (see below).
- **`LeafNode`**: Short-circuits as a no-op when `State == Succeeded`; otherwise acquires `n.Sem`, enters the `RetryPolicy` loop (resetting `Done = 0` before each retry), updates atomic progress/state, and notifies a single background coalescing persistence writer on state transitions.

#### Lock-Free Snapshot Walk (Read Path)
`SerialNode` and `ParallelNode` hold no mutexes and no mutable fields. Calling `Snapshot(root)` performs a lock-free post-order DFS over the immutable topology, reading each leaf's atomic snapshot and reducing bottom-up:

- **Derived State Priority (evaluated top-to-bottom)**:
  1. Any child `Failed` $\to$ **`Failed`**
  2. Else any child `Running` or `Retrying` $\to$ **`Running`**
  3. Else all children `Succeeded` $\to$ **`Succeeded`**
  4. Else any child `Canceled` $\to$ **`Canceled`**
  5. Else at least one child has left `Pending` (e.g., an earlier sibling `Succeeded` while a later sibling is still `Pending`) $\to$ **`Running`**
  6. Otherwise (all children `Pending`) $\to$ **`Pending`**
- **Deterministic `RootCauseError` Aggregation**: Both `Snapshot` and `ParallelNode` execution scan `Children[0..N-1]` in **static declaration order**, collect errors exclusively from children in `State == Failed` (ignoring `Canceled` siblings), and combine multiple concurrent `Failed` errors via `errors.Join`. Declaration-order scanning guarantees deterministic error output regardless of goroutine scheduling timing while preserving every genuine concurrent failure.
- **Derived Progress**: Sums `(Done, Total)` across leaves sharing the same `WorkUnit` (for a `Succeeded` leaf with `Total > 0`, `Done` counts as `Total`).
- **`apiv1` Projection**: Grouping nodes by `Labels["coll"]` projects the exact `RestoreStatus` / `BackupStatus` views consumed by `core/apiv1/render.go`, while enabling a full tree dump for debugging.

### 7. Persistence & Crash Resume

1. **Deterministic Path `NodeID`s**: Assigned from the static tree path at build time (e.g., `restore/coll:db.orders/part:2026_q4/l0/batch:0`).
2. **Flat Persistence Schema**: Instead of nested domain-specific structs, persistence stores the resolved static `Plan` plus a flat map `map[NodeID]PersistedNodeState{State, Checkpoint, Error, UpdatedAt}`.
3. **Unified Build Path for Fresh Run and Resume**:
   - `tree := BuildRestoreTree(savedPlan)` (the exact same builder used on initial execution)
   - `Hydrate(tree, savedNodes)` (restores previously completed leaves directly to `Succeeded` with `Hydrated: true`, and preloads saved checkpoints into incomplete leaves)
   - `Run(ctx, tree)` (`Succeeded` subtrees short-circuit without touching persistence; incomplete leaves inspect `LoadCheckpoint`, e.g., reusing an existing `milvus_job_id`, and resume execution).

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
- **叶子节点高度自治**：每个 `LeafNode` 独立管理自身的状态机、重试策略（`RetryPolicy`）、工作量进度（`done / total`）及幂等续跑所需的私有 Checkpoint。
- **父节点无状态、零锁聚合**：`SerialNode` 与 `ParallelNode` 不持有互斥锁、不存冗余可变状态，任何时刻通过纯函数自底向上推导状态与进度。
- **向后兼容 `apiv1`**：现有的 `/get_backup`、`/get_restore`（`core/apiv1/render.go`）及 CLI 进度条无缝切换为对带标签树快照的只读投影。

#### 非目标与硬性约束（Non-Goals & Hard Constraints）
- **禁止运行期动态展开子树**：树拓扑必须在构建期（Plan 阶段）100% 静态定型并冻结，运行期严禁增删节点或动态挂载子树。不可变拓扑（Immutable Topology）保证了树结构遍历完全免锁、`NodeID` 绝对确定，并允许在任务启动前静态校验信号量获取层级以杜绝死锁。
- **不做任意连边的通用 DAG 引擎**：禁止基于字符串 ID 的任意连边，从结构上根除环路（Cycle）与悬空依赖。
- **不做无类型的跨节点传参总线**：禁止引入 `map[string]any` 上下文包；少量强类型协作对象（如 `metaBuilder`）仍在建树期通过 Go 结构体字段安全绑定。

### 3. 核心抽象与原语

建树完成后，整棵树严格只包含以下 3 种节点：

| 节点类型 | 核心职责 | 是否持有可变状态 | 调度语义 |
| :--- | :--- | :--- | :--- |
| **`SerialNode`** | 串行组合与**屏障** | 否（由子节点实时推导） | 严格按 `Children[0..N-1]` 顺序执行；前序未 `Succeeded` 时后续节点保持 `Pending` |
| **`ParallelNode`** | 并行扇出与汇聚 | 否（由子节点实时推导） | 并发启动所有 `Children`；任一子树最终失败则取消其余在途兄弟的 `context` |
| **`LeafNode`** | 原子业务执行单元 | **是**（原子变量 / 细粒度锁） | 若已 `Succeeded` 无副作用直接返回 → 获取信号量 → 按自身 `RetryPolicy` 执行重试 → 落盘 Checkpoint |

*(核心 Go 接口定义与 `tasktree.Serial` / `tasktree.Parallel` / `tasktree.Leaf` 构建示例见上方英文版第 3 节代码片段。)*

### 4. 典型业务拓扑映射

#### 4.1 Backup（集群级 `FlushAll` 屏障 vs 单表 `SerialFlush`）

在 `BulkFlush` 模式下，`FlushAll` 需要拦住所有表的 DML 数据拷贝，但不能拦任何表的 DDL 元数据读取。由于严禁运行期动态展开子树，Plan 阶段在列完 DB 与 Collection 后直接为每张表构建好固定的 `coll-X-dml` 叶子节点；待 `flush-all` 通过屏障解锁 `coll-X-dml` 后，`coll-X-dml` 在内部拉取 Segment 清单并通过 `nc.SetTotal(bytes)` / `nc.AddDone(bytes)` 动态更新工作量数值，树结构本身保持不变。信号量严格遵循现有三级层次（`DMLSem -> SegSem -> CopySem`）：表级并发由外层 `all-dmls` 节点持有的 `DMLSem`（`sem:dml`）控制，而 `SegSem` 与 `CopySem` 在 `coll-X-dml.Execute` 内部按 Segment 与文件拷贝逐层获取，绝不在表级叶子上直接绑定 `CopySem`：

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

### 5. 叶子生命周期、自治重试与限流纪律

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Succeeded : Hydrate (Resume 恢复已持久化的 Succeeded)
    Pending --> Running : 获取信号量成功
    Pending --> Canceled : 排队等信号量时父级 ctx 已取消
    Running --> Succeeded : Execute 返回 nil
    Running --> Retrying : 可重试错误且未超上限
    Retrying --> Running : Backoff 到期重入 (引擎自动重置 Done = 0)
    Retrying --> Canceled : Backoff 期间父级 ctx 取消
    Running --> Failed : 不可重试错误 或 重试耗尽
    Running --> Canceled : 兄弟节点失败触发父级 ctx 取消
```

1. **统一 `Succeeded` 语义（不引入独立的 `Skipped` 状态）**：`LeafState` 严格只包含 6 种状态：`Pending`、`Running`、`Retrying`、`Succeeded`、`Failed`、`Canceled`。Resume 启动前，`Hydrate` 将上次已完成的叶子直接恢复为 `Succeeded`（仅在内存快照上附带只读诊断标记 `Hydrated: true`）。`Run` 遇到 `Succeeded` 叶子时作为纯空操作（no-op）直接返回 `nil`，不修改状态也不重写持久化记录，从而保证多次 Resume 绝不会破坏持久态中的 `Succeeded`。
2. **严格区分 `Failed`（罪魁祸首）与 `Canceled`（连带取消）**：当某个叶子重试耗尽进入 `Failed` 后，外层 `ParallelNode` 取消 `subCtx`。其余在途兄弟节点因收到 `ctx.Err()` 退出时标记为 **`Canceled`** 而非 `Failed`。排障与上报错误时直接提取树上 `Failed` 叶子的错误，彻底告别满屏 `context canceled` 掩盖第一现场的问题。
3. **排队态不虚标 `Running`**：叶子在获取自身信号量（`Sem.Acquire`）阻塞期间保持 `Pending`，拿到并发槽位真正开始执行后才切换为 `Running`。
4. **重试自动归零 `Done = 0` 约定**：在 `Retrying -> Running` 进入下一轮重试前，`LeafNode` 外壳自动将该叶子的 `Done` 重置为 `0`（保留 `Total`），防止业务增量调用 `AddDone(delta)` 在多次重试后累加导致 `Done > Total`。若任务基于 Checkpoint 从半途接管进度（如跳过已拷贝文件或复用既有 Milvus Import Job），可在 `Execute` 开头显式调用 `nc.SetDone(offset)` 设定起始进度基线。
5. **构建期静态信号量死锁检查**：得益于树拓扑静态不可变，建树完成时即可对所有“根 → 叶”路径做一次静态扫描，校验树上嵌套信号量严格遵守自顶向下的层级顺序（如 Restore 的 `collSem -> importSem`），同时确保叶子 `Execute` 内部获取的细粒度信号量（如 Backup 在 `DMLSem` 分支内部获取的 `SegSem -> CopySem`，`DDLSem` 独立正交）严格低于外层分支层级，在开跑前拦截死锁隐患。
6. **瞬态资源租约与清理纪律（采用 Go `defer`，不建模为持久化树节点）**：诸如客户端连接开关、集群级或表级 `PauseGC` / `ResumeGC` 租约续期（`core/backup/gc_controller.go`）以及导入临时目录清理等成对 RAII 操作，本质是**与单次运行绑定的瞬态资源守卫**而非一次性持久化里程碑，严禁拆成两个 `LeafNode` 塞进 `SerialNode`（否则中间步骤失败会跳过清理，且 Resume 时会把已持久化的 `PauseGC` 当成已完成步骤跳过，导致续跑裸奔）。首版遵循 YAGNI 原则直接复用 Go 词法作用域：
   - **整作业级租约/连接**（如集群级 `PauseGC` / `ResumeGC`、`closeClients`）：保留在 `tasktree.Run(ctx, root)` 外层的启动器中通过 Go `defer` 包裹，首次运行与每次 Resume 均自然重拿租约、退出必释放。
   - **单叶子级租约/清理**（如表级 `PauseCollectionGC` / `ResumeCollectionGC`、单任务 `staging.Cleanup`）：保留在 `LeafTask.Execute` 内部通过 Go `defer` 管理，并将细粒度瞬态网络重试（如 `storage.Copier` 与单次 RPC 重试）留在租约作用域内层，不在租约外层做整表退避重入。
   - **独立的清理上下文（Detached Cleanup Context）**：所有需要发 RPC 或操作存储的 `defer` 清理函数，必须使用基于 `context.WithoutCancel(ctx)` 派生并附带独立超时的 `cleanupCtx`，防止因兄弟节点失败取消父 `ctx` 而导致清理请求发不出去。
   - **未来按需演进路径**：待后续真正出现跨多个叶子的子树级清理需求（如将全局 2PC Barrier 拆分为独立的 Prepare 与 Commit 子树）时，再按需为节点扩展不入持久态的瞬态 `WithBracket(before, after)` 钩子，无需引入第四种持久化节点类型。

### 6. 双通道遍历：执行（写）与无锁快照（读）

#### 执行遍历（写通道）
- **`SerialNode`**：`for _, child := range n.Children { if err := Run(ctx, child); err != nil { return err } }`
- **`ParallelNode`**：`errgroup.WithContext(ctx)`，在派生子协程前按需获取 `n.Sem`；`g.Wait()` 结束后按子节点声明顺序聚合返回所有 `Failed` 子节点的确定性错误（见下文）。
- **`LeafNode`**：若 `State == Succeeded` 无副作用直接短路返回；否则获取 `n.Sem`，进入 `RetryPolicy` 循环（每次重试前自动重置 `Done = 0`），更新原子进度/状态，并在状态跃迁时通过非阻塞通知交由后台单协程合并刷盘器（Coalescing Persistence Writer）落盘。

#### 无锁快照（读通道）
`SerialNode` 与 `ParallelNode` 零锁、零可变字段。调用 `Snapshot(root)` 时对不可变树做无锁后序 DFS，读取各叶子的原子快照并自底向上归约：

- **派生状态优先级（自上而下依次匹配）**：
  1. 任一子节点为 `Failed` $\to$ **`Failed`**
  2. 否则任一子节点为 `Running` 或 `Retrying` $\to$ **`Running`**
  3. 否则全部子节点均为 `Succeeded` $\to$ **`Succeeded`**
  4. 否则任一子节点为 `Canceled` $\to$ **`Canceled`**
  5. 否则至少有一个子节点已离开 `Pending`（例如前序兄弟已 `Succeeded`、后序兄弟仍在 `Pending`） $\to$ **`Running`**
  6. 其余情况（全部子节点均为 `Pending`） $\to$ **`Pending`**
- **确定性的 `RootCauseError` 聚合规则**：无论是 `Snapshot` 还是 `ParallelNode` 的返回错误，均严格按 **`Children[0..N-1]` 的静态声明顺序**扫描子节点，仅收集 `State == Failed` 子节点的错误（完全忽略被动 `Canceled` 的兄弟节点），并在存在多个并发真失败时通过 `errors.Join` 合并。按静态声明顺序收集消除了协程调度时序带来的随机性，同时保留所有真实的并发根因错误。
- **派生进度**：汇总相同 `WorkUnit` 下所有叶子的 `(Done, Total)`（对于已 `Succeeded` 且 `Total > 0` 的叶子，按 `Done = Total` 计入）。
- **`apiv1` 兼容投影**：按节点上的 `Labels["coll"]` 归组即可投影出现有 `core/apiv1/render.go` 所需的单表状态与百分比进度，同时可低成本输出完整的树形诊断视图。

### 7. 持久化与断点续传（Resume）

1. **确定性路径 `NodeID`**：建树时按静态层级生成唯一路径（如 `restore/coll:db.orders/part:2026_q4/l0/batch:0`）。
2. **扁平化状态存储**：持久化仅保存解析后的静态 `Plan` 以及一张扁平映射表 `map[NodeID]PersistedNodeState{State, Checkpoint, Error, UpdatedAt}`，不再维护深层嵌套的定制持久化结构。
3. **首次运行与 Resume 共用同一建树逻辑**：
   - 调用**同一个建树函数** `tree := BuildRestoreTree(savedPlan)`；
   - `Hydrate(tree, savedNodes)` 按 `NodeID` 将上次已完成的叶子直接恢复为 `Succeeded`（附带内存标记 `Hydrated: true`），并将未完成叶子的私有 `Checkpoint`（例如上次已提交的 `milvus_job_id`）预加载进对应节点；
   - 调用 `Run(ctx, tree)`：`Succeeded` 子树无副作用直接短路，未完成叶子通过 `LoadCheckpoint` 读取检查点原地续跑，彻底消除 `core/restore/resume.go` 中的平行 `rebuild` 代码。

### 8. 渐进式演进路线与待定决策

1. **Phase 1 — 沉淀 `internal/tasktree` 核心包**：实现不可变 `SerialNode` / `ParallelNode` / `LeafNode`、静态信号量层级校验、重试循环、无锁 `Snapshot` 与合并持久化钩子，配齐单元测试。
2. **Phase 2 — 迁移 `core/restore`**：用统一的 `BuildRestoreTree` 同时驱动首次执行与 `Resume`，下线 `core/restore/resume.go` 的平行组装逻辑与 `internal/jobstate/restore*.go` 的定制半区状态。
3. **Phase 3 — 迁移 `core/backup` 等其余任务**：将 `BulkFlush` / `SerialFlush` / `SkipFlush` 表达为树拼装策略，删除 `markUnstartedDMLFailed` 等跨节点手工状态修补，最终退役 `core/tasklet`。

#### 待定决策（Open Questions）
1. **软失败（`Warned`）状态语义**：对于 `backupRPCChannelPOS` 这类“失败仅告警、不阻断后续备份”的步骤，是在引擎层支持显式的 `Warned` 终态（在树快照中可见但不中断 `SerialNode`），还是保持引擎只认成功/失败、由业务 `Execute` 内部吞掉错误并打日志？
2. **首个迁移切入点**：Phase 2 优先切入 `core/restore`（直接消除 `resume.go` 双写组装，收益最集中）还是 `core/backup`？
