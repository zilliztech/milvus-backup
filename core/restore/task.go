package restore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/samber/lo"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/core/restore/conv"
	"github.com/zilliztech/milvus-backup/core/restore/fieldid"
	"github.com/zilliztech/milvus-backup/core/tasklet"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
	"github.com/zilliztech/milvus-backup/internal/snapshotsource"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

type DBMapping struct {
	Target   string
	WithProp bool
}

type SkipParams = restoreplan.SkipParams
type CollOverride = restoreplan.CollOverride

type Plan struct {
	// BackupFilter filters databases and collections from the backup.
	// It is mainly for backward compatibility and can be
	// removed after the dbCollection parameter is completely deprecated.
	BackupFilter filter.Spec

	// mapping
	DBMapper   map[string][]DBMapping
	CollMapper CollMapper

	// CollOverrides contains per-collection overrides keyed by target "db.coll" string.
	CollOverrides map[string]CollOverride

	// TaskFilter filters databases and collections after mapping.
	TaskFilter filter.Spec
}

// CollMapper is the interface for renaming collection.
type CollMapper interface {
	// TargetNames renames the given collection name (database and collection) according to the renaming rules.
	TargetNames(collRef collref.Name) []collref.Name
}

var _ CollMapper = (*DefaultCollMapper)(nil)

// DefaultCollMapper is the default collMapper that returns the original name.
type DefaultCollMapper struct{}

func NewDefaultCollMapper() *DefaultCollMapper { return &DefaultCollMapper{} }
func (r *DefaultCollMapper) TargetNames(collRef collref.Name) []collref.Name {
	return []collref.Name{collRef}
}

var _ CollMapper = (*SuffixMapper)(nil)

// SuffixMapper mapping the collection by adding a suffix.
type SuffixMapper struct {
	suffix string
}

func NewSuffixMapper(suffix string) *SuffixMapper { return &SuffixMapper{suffix: suffix} }

func (s *SuffixMapper) TargetNames(collRef collref.Name) []collref.Name {
	return []collref.Name{collref.New(collRef.DBName(), collRef.CollName()+s.suffix)}
}

var _ CollMapper = (*TableMapper)(nil)

// TableMapper generates target collection names from source collection names by looking up a mapping table.
type TableMapper struct {
	DBWildcard  map[string]string         // dbName -> newDbName, from db1.*:db2.*
	NameMapping map[string][]collref.Name // dbName.collName -> newCollName, from db1.coll1:db2.coll2 and coll1:coll2
}

func (r *TableMapper) TargetNames(collRef collref.Name) []collref.Name {
	if newNames, ok := r.NameMapping[collRef.String()]; ok {
		return newNames
	}

	if newDBName, ok := r.DBWildcard[collRef.DBName()]; ok {
		return []collref.Name{collref.New(newDBName, collRef.CollName())}
	}

	return []collref.Name{collRef}
}

type Secondary = restoreplan.SecondaryEndpoint
type Option = restoreplan.Option

type TaskArgs struct {
	TaskID string

	Backup *backuppb.BackupInfo

	Plan   *Plan
	Option *Option

	Params *cfg.Config

	BackupDir     string
	BackupStorage storage.Client
	MilvusStorage storage.Client

	Store *jobstate.Store
}

var ErrDuplicateTarget = errors.New("restore: duplicate target collection")

const _defaultReplicateProbeTimeout = 2 * time.Second

// errReplicateProbeTimeout marks the short caller deadline used for the
// best-effort replication probe on Milvus 2.6 targets. Carrying it as the
// context cause separates our probe deadline (expected on unconfigured 2.6
// clusters without milvus-io/milvus#52687) from real RPC errors.
var errReplicateProbeTimeout = errors.New("replicate configuration probe timed out")

type Task struct {
	collTargets []collTarget

	args TaskArgs
	plan tasklet.Tasklet

	// format is the backup's, which decides how every collection in it is restored.
	format string
	// snapshotSource is where the bundles are read from, and is only set for the
	// snapshot format.
	snapshotSource snapshotsource.Source

	// copyMode is parsed once from the transfer policy for binlog restores.
	copyMode storage.CopyMode
	// copier stages binlogs from BackupStorage into MilvusStorage under a
	// shared concurrency budget when staging is needed.
	copier storage.Copier

	grpc    milvus.Grpc
	restful milvus.Restful
	// secondaries talk to the secondary clusters given with the secondaries
	// option; empty when the restore commits single-phase.
	secondaries []importSecondary

	// replicateProbeTimeout overrides _defaultReplicateProbeTimeout for the
	// best-effort 2.6 replication probe; zero uses the default.
	replicateProbeTimeout time.Duration

	bulkInsertSem *semaphore.Weighted

	// tracker is the job's write handle on the job state store, minted at
	// construction; the plans mint their per-collection handles from it.
	tracker *jobstate.RestoreTracker

	logger *zap.Logger
}

func NewTask(ctx context.Context, args TaskArgs) (*Task, error) {
	// Without this an unknown format would go down the binlog path, find no segments, and
	// report a successful restore of an empty collection.
	format := args.Backup.GetFormat()
	if format != meta.FormatBinlog && format != meta.FormatSnapshot {
		return nil, fmt.Errorf("restore: backup %s was taken in the %q format, which this version of milvus-backup cannot restore",
			args.Backup.GetName(), format)
	}
	if args.Option.SnapshotSourceKey == snapshotsource.SourceKeyRelative && format != meta.FormatSnapshot {
		return nil, fmt.Errorf("restore: snapshot_source=own_bucket applies only to a snapshot format backup, but backup %s was taken in the %q format",
			args.Backup.GetName(), format)
	}

	logger := log.With(zap.String("backup_name", args.Backup.GetName()), zap.String("task_id", args.TaskID))

	if args.Plan == nil {
		args.Plan = &Plan{}
	}
	task := &Task{
		args: args,

		format: format,

		bulkInsertSem: semaphore.NewWeighted(int64(args.Params.Restore.Concurrency.ImportJobs.Val)),

		logger: logger,
	}

	var copyOpt storage.CopierOpt
	if format == meta.FormatSnapshot {
		// Secondaries need an import job to commit two-phase, so their auto path
		// is the import api rather than the restore api. The target's capabilities
		// are checked at plan time, once the client is up.
		strategy := snapshotStrategy(args.Option)
		if err := checkSnapshotSupport(args.Option, strategy); err != nil {
			return nil, err
		}
		if ignored := snapshotIgnoredOptions(args.Option, strategy); len(ignored) != 0 {
			logger.Warn("options do not apply to a snapshot format backup restored with the restore api and are ignored",
				zap.Strings("options", ignored))
		}

		source, err := snapshotsource.New(ctx, args.MilvusStorage.Config(), args.BackupStorage.Config(), args.BackupDir,
			strategy == StrategyImportSnap, args.Option.SnapshotSourceKey)
		if err != nil {
			return nil, err
		}
		task.snapshotSource = source
		logger.Info("restore from snapshot bundles",
			zap.String("source_uri", source.DirURI),
			zap.Bool("external_spec_set", source.ExternalSpec != ""),
			zap.Bool("source_sas_set", source.SourceSASSet))
	} else {
		var err error
		copyOpt, err = storage.NewCopierOpt(args.Params.Transfer)
		if err != nil {
			return nil, fmt.Errorf("restore: parse transfer mode: %w", err)
		}
		task.copyMode = copyOpt.Mode
		logger.Info("resolved transfer mode",
			zap.String("transfer_mode", copyOpt.Mode.String()),
			zap.Bool("staging", task.needStaging()))
	}

	task.collTargets = task.collectionTargets(args.Backup)
	seen := make(map[collref.Name]bool, len(task.collTargets))
	for _, coll := range task.collTargets {
		if seen[coll.target] {
			return nil, fmt.Errorf("%w %s", ErrDuplicateTarget, coll.target)
		}
		seen[coll.target] = true
	}

	metaOnly := args.Option != nil && args.Option.MetaOnly
	if format == meta.FormatBinlog && !metaOnly && task.needStaging() {
		copier, err := storage.NewCopier(args.BackupStorage, args.MilvusStorage, copyOpt)
		if err != nil {
			return nil, fmt.Errorf("restore: create storage copier: %w", err)
		}
		task.copier = copier
	}

	enableResume := args.Option != nil && args.Option.EnableResume
	var err error
	task.tracker, err = args.Store.AddRestoreTask(args.TaskID, enableResume)
	if err != nil {
		return nil, err
	}

	return task, nil
}

// snapshotStrategy resolves the one secondary-dependent auto choice: two-phase
// commit belongs to import jobs, so a snapshot restore with secondaries must use
// the import api. Without secondaries auto keeps the faster restore api path.
func snapshotStrategy(opt *Option) Strategy {
	if opt.Strategy == StrategyAuto && len(opt.Secondaries) != 0 {
		return StrategyImportSnap
	}
	return opt.Strategy
}

// checkSnapshotSupport refuses the options no snapshot data path can honor, and —
// keyed on the resolved strategy — the ones only the import path honors. The restore
// api path hands the whole restore to Milvus: it creates the collection from the
// schema in the bundle, restores its indexes and partitions, and copies the data in, so
// options that ask for something else would silently hand back a collection nobody
// asked for. The import path creates the collection through the ordinary DDL task and
// honors them. skip_params needs neither list: on the restore path the skipped keys
// are dropped with delete_keys once the job completes, on the import path they are
// simply not written, both matching what the binlog path achieves at creation time.
func checkSnapshotSupport(opt *Option, strategy Strategy) error {
	var unsupported []string
	if opt.TruncateBinlogByTs {
		unsupported = append(unsupported, "truncate_binlog_by_ts")
	}
	// A description override stays available on both paths: the restore api applies it
	// with an AlterCollection once the job completes, the import path sets it at
	// creation time. A shard_num override is checked per collection, where the bundle's
	// shard count is known.
	if len(unsupported) != 0 {
		return fmt.Errorf("restore: %s cannot be used with a snapshot format backup",
			strings.Join(unsupported, ", "))
	}

	if strategy == StrategyImportSnap {
		return nil
	}
	var restoreOnly []string
	if len(opt.Secondaries) != 0 {
		restoreOnly = append(restoreOnly, "secondaries")
	}
	if opt.SkipCreateCollection {
		restoreOnly = append(restoreOnly, "skip_create_collection")
	}
	if opt.MetaOnly {
		restoreOnly = append(restoreOnly, "meta_only")
	}
	if len(opt.EZKMapping) != 0 {
		restoreOnly = append(restoreOnly, "ezk_mapping")
	}
	if len(restoreOnly) != 0 {
		return fmt.Errorf("restore: %s cannot be used with the restore api strategy; the import_snap strategy supports them, on a Milvus 3.0.4 or newer target",
			strings.Join(restoreOnly, ", "))
	}

	return nil
}

// snapshotIgnoredOptions names the options the restore api path does not read: Milvus
// restores the bundle's own indexes either way. The import path creates indexes through
// the ordinary DDL task, so the index options are honored there. A strategy pin that
// mismatches the snapshot format is not ignored but refused, at plan selection.
func snapshotIgnoredOptions(opt *Option, strategy Strategy) []string {
	if strategy == StrategyImportSnap {
		return nil
	}

	var ignored []string
	if opt.DropExistIndex {
		ignored = append(ignored, "drop_exist_index")
	}
	if opt.RebuildIndex {
		ignored = append(ignored, "restore_index")
	}
	if opt.UseAutoIndex {
		ignored = append(ignored, "use_auto_index")
	}

	return ignored
}

func (t *Task) databaseTasks(backup *backuppb.BackupInfo) []*databaseTask {
	dbNames := lo.Map(backup.GetDatabaseBackups(), func(db *backuppb.DatabaseBackupInfo, _ int) string { return db.GetDbName() })
	t.logger.Info("databases in backup", zap.Strings("db_names", dbNames))
	dbBackups := t.filterDBBackup(backup.GetDatabaseBackups())
	dbNames = lo.Map(dbBackups, func(db *backuppb.DatabaseBackupInfo, _ int) string { return db.GetDbName() })
	t.logger.Info("databases backup after filtering", zap.Strings("db_names", dbNames))
	dbTasks := t.newDBTasks(dbBackups)
	dbNames = lo.Map(dbTasks, func(db *databaseTask, _ int) string { return db.targetName })
	t.logger.Info("databases task after mapping", zap.Strings("db_names", dbNames))
	dbTasks = t.filterDBTask(dbTasks)
	dbNames = lo.Map(dbTasks, func(db *databaseTask, _ int) string { return db.targetName })
	t.logger.Info("databases task after filtering", zap.Strings("db_names", dbNames))
	return dbTasks
}

func (t *Task) collectionTargets(backup *backuppb.BackupInfo) []collTarget {
	collNames := lo.Map(backup.GetCollectionBackups(), func(coll *backuppb.CollectionBackupInfo, _ int) string {
		return collref.New(coll.GetDbName(), coll.GetCollectionName()).String()
	})
	t.logger.Info("collections in backup", zap.Strings("coll_names", collNames))
	collBackups := t.filterCollBackup(backup.GetCollectionBackups())
	collNames = lo.Map(collBackups, func(coll *backuppb.CollectionBackupInfo, _ int) string {
		return collref.New(coll.GetDbName(), coll.GetCollectionName()).String()
	})
	t.logger.Info("collections backup after filtering", zap.Strings("coll_names", collNames))
	dbBackups := t.filterDBBackup(backup.GetDatabaseBackups())
	collTargets := t.newCollTargets(dbBackups, collBackups)
	collNames = lo.Map(collTargets, func(tgt collTarget, _ int) string { return tgt.target.String() })
	t.logger.Info("collections task after mapping", zap.Strings("colls", collNames))
	collTargets = t.filterCollTask(collTargets)
	collNames = lo.Map(collTargets, func(tgt collTarget, _ int) string { return tgt.target.String() })
	t.logger.Info("collections task after filtering", zap.Strings("colls", collNames))
	return collTargets
}

func (t *Task) filterDBBackup(dbBackups []*backuppb.DatabaseBackupInfo) []*backuppb.DatabaseBackupInfo {
	return lo.Filter(dbBackups, func(dbBackup *backuppb.DatabaseBackupInfo, _ int) bool {
		return t.args.Plan.BackupFilter.AllowDB(dbBackup.GetDbName())
	})
}

func (t *Task) filterCollBackup(collBackups []*backuppb.CollectionBackupInfo) []*backuppb.CollectionBackupInfo {
	return lo.Filter(collBackups, func(collBackup *backuppb.CollectionBackupInfo, _ int) bool {
		collRef := collref.New(collBackup.GetDbName(), collBackup.GetCollectionName())
		return t.args.Plan.BackupFilter.AllowName(collRef)
	})
}

func (t *Task) newDBTask(dbBak *backuppb.DatabaseBackupInfo) []*databaseTask {
	mappings, ok := t.args.Plan.DBMapper[dbBak.GetDbName()]
	if !ok {
		t.logger.Debug("no mapping for database, restore directly", zap.String("db_name", dbBak.GetDbName()))
		task := newDatabaseTask(t.grpc, dbBak, dbBak.GetDbName())
		return []*databaseTask{task}
	}

	tasks := make([]*databaseTask, 0, len(mappings))
	for _, mapping := range mappings {
		t.logger.Debug("generate restore database task", zap.String("source", dbBak.GetDbName()), zap.String("target", mapping.Target))
		task := newDatabaseTask(t.grpc, dbBak, mapping.Target)
		tasks = append(tasks, task)
	}

	return tasks
}

func (t *Task) newDBTasks(dbBackups []*backuppb.DatabaseBackupInfo) []*databaseTask {
	dbTasks := make([]*databaseTask, 0, len(dbBackups))
	for _, dbBackup := range dbBackups {
		tasks := t.newDBTask(dbBackup)
		dbTasks = append(dbTasks, tasks...)
	}

	return dbTasks
}

func (t *Task) newCollTarget(dbBackup *backuppb.DatabaseBackupInfo, collBackup *backuppb.CollectionBackupInfo) []collTarget {
	source := collref.New(collBackup.GetDbName(), collBackup.GetCollectionName())
	mapper := t.args.Plan.CollMapper
	if mapper == nil {
		mapper = NewDefaultCollMapper()
	}
	targets := mapper.TargetNames(source)

	collTargets := make([]collTarget, 0, len(targets))
	for _, target := range targets {
		t.logger.Debug("generate restore collection task", zap.String("source", source.String()), zap.String("target", target.String()))

		collTargets = append(collTargets, collTarget{
			dbBackup:     dbBackup,
			collBackup:   collBackup,
			target:       target,
			collOverride: t.args.Plan.CollOverrides[target.String()],
		})
	}

	return collTargets
}

func (t *Task) newCollTargets(dbBackups []*backuppb.DatabaseBackupInfo, collBackups []*backuppb.CollectionBackupInfo) []collTarget {
	nameDBBackup := lo.SliceToMap(dbBackups, func(dbBackup *backuppb.DatabaseBackupInfo) (string, *backuppb.DatabaseBackupInfo) {
		return dbBackup.GetDbName(), dbBackup
	})

	collTargets := make([]collTarget, 0, len(collBackups))
	for _, collBackup := range collBackups {
		dbBackup := nameDBBackup[collBackup.GetDbName()]
		collTargets = append(collTargets, t.newCollTarget(dbBackup, collBackup)...)
	}

	return collTargets
}

func (t *Task) filterDBTask(dbTask []*databaseTask) []*databaseTask {
	return lo.Filter(dbTask, func(task *databaseTask, _ int) bool {
		return t.args.Plan.TaskFilter.AllowDB(task.targetName)
	})
}

func (t *Task) filterCollTask(collTargets []collTarget) []collTarget {
	return lo.Filter(collTargets, func(target collTarget, _ int) bool {
		return t.args.Plan.TaskFilter.AllowName(target.target)
	})
}

// checkCollsExist check if the collection exist in target milvus, if collection exist, return error.
func (t *Task) checkCollsExist(ctx context.Context, collTargets []collTarget) error {
	for _, tgt := range collTargets {
		if err := t.checkCollExist(ctx, tgt.target); err != nil {
			return err
		}
	}

	return nil
}

func (t *Task) checkCollExist(ctx context.Context, target collref.Name) error {
	has, err := t.grpc.HasCollection(ctx, target.DBName(), target.CollName())
	if err != nil {
		return fmt.Errorf("restore: check collection %w", err)
	}

	if t.args.Option.SkipCreateCollection && t.args.Option.DropExistCollection {
		return fmt.Errorf("restore: skip create and drop exist collection can not be true at the same time collection %s", target.String())
	}

	// collection not exist and not create collection
	if !has && t.args.Option.SkipCreateCollection {
		return fmt.Errorf("restore: collection not exist, database %s collection %s", target.DBName(), target.CollName())
	}

	// collection existed and not drop collection
	if has && !t.args.Option.SkipCreateCollection && !t.args.Option.DropExistCollection {
		return fmt.Errorf("restore: collection already exist, database %s collection %s", target.DBName(), target.CollName())
	}

	return nil
}

func newSecondaryRestful(primary *cfg.MilvusConfig, secondary Secondary) (*milvus.RestfulClient, error) {
	secondaryCfg := *primary
	secondaryCfg.Rest.Endpoint.Val = secondary.Address
	// The primary's server name is its certificate's SAN, which does not
	// describe another cluster; verify the secondary by its own address.
	secondaryCfg.Rest.ServerName.Val = ""
	if secondary.Token != "" {
		return milvus.NewRestfulWithToken(&secondaryCfg, secondary.Token)
	}
	return milvus.NewRestful(&secondaryCfg)
}

func (t *Task) closeClients() {
	if t.grpc != nil {
		if err := t.grpc.Close(); err != nil {
			t.logger.Warn("close grpc client", zap.Error(err))
		}
		t.grpc = nil
	}
}

var _ tasklet.Tasklet = (*Task)(nil)

// Tracker returns the handle for this restore's current state.
func (t *Task) Tracker() *jobstate.RestoreTracker { return t.tracker }

func (t *Task) Execute(ctx context.Context) error {
	_, err := t.ExecuteWithResult(ctx)
	return err
}

// ExecuteWithResult returns the settlement of this invocation for synchronous callers.
func (t *Task) ExecuteWithResult(ctx context.Context) (jobstate.RestoreStatus, error) {
	if !t.tracker.Start() {
		return jobstate.RestoreStatus{}, jobstate.ErrRestoreConflict
	}
	return t.run(ctx, nil)
}

// run executes an admitted restore and publishes its terminal state after closing clients.
func (t *Task) run(ctx context.Context, saved *restoreplan.Plan) (jobstate.RestoreStatus, error) {
	err := t.executePlan(ctx, saved)
	if err != nil {
		t.logger.Error("restore task failed", zap.Error(err))
	} else {
		t.logger.Info("restore task finished")
	}
	return t.tracker.Finish(err), err
}

// Each execution uses fresh clients, including when rebuilding a saved plan.
func (t *Task) executePlan(ctx context.Context, saved *restoreplan.Plan) error {
	grpcCli, err := milvus.NewGrpc(&t.args.Params.Milvus)
	if err != nil {
		return fmt.Errorf("restore: create grpc client: %w", err)
	}
	t.grpc = grpcCli
	defer t.closeClients()

	restfulCli, err := milvus.NewRestful(&t.args.Params.Milvus)
	if err != nil {
		return fmt.Errorf("restore: create restful client: %w", err)
	}
	t.restful = restfulCli

	for _, secondary := range t.args.Option.Secondaries {
		secondaryCli, err := newSecondaryRestful(&t.args.Params.Milvus, secondary)
		if err != nil {
			return fmt.Errorf("restore: create secondary restful client for %s: %w", secondary.Address, err)
		}
		t.secondaries = append(t.secondaries, importSecondary{addr: secondary.Address, cli: secondaryCli})
	}

	if saved == nil {
		err = t.prepare(ctx)
	} else {
		err = t.rebuild(ctx, saved)
	}
	if err != nil {
		return err
	}
	if err := t.plan.Execute(ctx); err != nil {
		return fmt.Errorf("restore: run collection plan %w", err)
	}
	return nil
}

func (t *Task) prepare(ctx context.Context) error {
	// The server is only known once the client is connected, so this cannot be part of
	// NewTask. Checking it once here beats one identical failure per collection.
	if t.format == meta.FormatSnapshot && !t.grpc.HasFeature(milvus.Snapshot) {
		return fmt.Errorf("restore: a snapshot format backup needs a milvus 3.0 or newer server")
	}

	// Two-phase commit belongs to import jobs. meta_only runs DDL only and
	// never submits an import job; snapshot's restore api has no import job
	// either, while its import path has the same replication contract as binlog.
	usesImportJobs := !t.args.Option.MetaOnly &&
		(t.format == meta.FormatBinlog ||
			(t.format == meta.FormatSnapshot && snapshotStrategy(t.args.Option) == StrategyImportSnap))
	if usesImportJobs {
		if err := t.checkImport2PCSetup(ctx); err != nil {
			return err
		}
	}

	dbTasks := t.databaseTasks(t.args.Backup)
	collTargets := t.collTargets

	// Selecting the plan before anything touches the target keeps a strategy
	// pin that mismatches the backup a pure validation failure, with no RBAC
	// or database side effects behind it. Building the plan reads the backup
	// bucket — the whole work tree is enumerated here — but writes nothing.
	plan, err := t.selectPlan(ctx, collTargets)
	if err != nil {
		return fmt.Errorf("restore: select plan: %w", err)
	}

	// Nothing has touched the target yet: refuse a backup whose columns the
	// create path cannot key back to their source ids before any database,
	// RBAC or collection side effect.
	if err := t.checkFieldIDsReproducible(collTargets, plan); err != nil {
		return fmt.Errorf("restore: check source field ids: %w", err)
	}

	if err := t.restoreRBAC(ctx); err != nil {
		return fmt.Errorf("restore: restore rbac %w", err)
	}

	if err := t.runDBTasks(ctx, dbTasks); err != nil {
		return fmt.Errorf("restore: run database task %w", err)
	}

	if err := t.prepareDB(ctx, collTargets); err != nil {
		return fmt.Errorf("restore: prepare database %w", err)
	}

	if err := t.checkCollsExist(ctx, collTargets); err != nil {
		return fmt.Errorf("restore: check collection exist %w", err)
	}

	t.plan = plan
	if t.tracker.ResumeEnabled() {
		t.tracker.SavePlan(t.savedPlan(plan))
	}

	return nil
}

// checkFieldIDsReproducible is the pre-create half of the field id gate. It
// models the create path for every collection that will import rows, so a
// backup whose columns cannot be reproduced fails before a target collection is
// dropped or created. The post-create check in the ddl task is the exact one;
// this one only buys an early, side-effect-free failure.
//
// Two paths are exempt. The restore api creates the collection from the
// bundle's own schema and keeps its ids. meta_only imports no row.
// skip_create_collection means the target was made outside restore and cannot
// be modeled here; the post-create check judges the real collection.
func (t *Task) checkFieldIDsReproducible(colls []collTarget, plan tasklet.Tasklet) error {
	switch plan.(type) {
	case *restoreSnapPlan, *metaOnlyPlan:
		return nil
	}
	if t.args.Option.SkipCreateCollection {
		t.logger.Info("skip create collection, source field ids are checked after the target is described")
		return nil
	}

	var errs []error
	for _, tgt := range colls {
		if !backupHasData(tgt.collBackup) {
			continue
		}
		if err := fieldid.CheckLegacy(tgt.collBackup.GetSchema()); err != nil {
			errs = append(errs, fmt.Errorf("collection %s: %w", tgt.target.String(), err))
		}
	}

	return errors.Join(errs...)
}

// checkImport2PCSetup validates the target cluster's replication state and
// secondaries option before any DDL runs. On 3.0+ targets, two-phase commit
// imports require secondaries iff the target is replicating. On 2.6.17+
// targets (which lack two-phase commit), Milvus rejects bulk imports in a
// replication topology outright, so plain restore probes with a short
// deadline and fails early here instead of leaving empty collections behind.
func (t *Task) checkImport2PCSetup(ctx context.Context) error {
	hasSecondaries := len(t.args.Option.Secondaries) != 0
	has2PC := t.grpc.HasFeature(milvus.Import2PC)

	if hasSecondaries && !has2PC {
		return fmt.Errorf("restore: the secondaries option asks for two-phase committed imports, which need a " +
			"Milvus 3.0 or newer target; this server is older")
	}
	if !has2PC && !t.grpc.HasFeature(milvus.ReplicateConfiguration) {
		// Servers before 2.6.17 either lack GetReplicateConfiguration or do not
		// forward it in distributed proxy mode, so skip the probe.
		return nil
	}

	probeCtx := ctx
	if !has2PC {
		timeout := t.replicateProbeTimeout
		if timeout <= 0 {
			timeout = _defaultReplicateProbeTimeout
		}
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeoutCause(ctx, timeout, errReplicateProbeTimeout)
		defer cancel()
	}

	repCfg, err := t.grpc.GetReplicateConfiguration(probeCtx)
	if err != nil {
		if hasSecondaries {
			return fmt.Errorf("restore: read the target's replication configuration to validate secondaries: %w", err)
		}
		if !has2PC && errors.Is(context.Cause(probeCtx), errReplicateProbeTimeout) {
			t.logger.Debug("replicate configuration probe timed out on 2.6 target, assuming non-replicating",
				zap.Error(err))
		} else {
			t.logger.Warn("cannot read the target's replication configuration, skipping the replication check",
				zap.Error(err))
		}
		return nil
	}
	// The same shape the server itself checks: a topology edge, or more than
	// one known cluster.
	replicating := repCfg != nil &&
		(len(repCfg.GetCrossClusterTopology()) > 0 || len(repCfg.GetClusters()) > 1)

	if hasSecondaries && !replicating {
		addresses := make([]string, 0, len(t.args.Option.Secondaries))
		for _, secondary := range t.args.Option.Secondaries {
			addresses = append(addresses, secondary.Address)
		}
		return fmt.Errorf("restore: secondaries are set (%s) but the target is not part of a replication "+
			"topology, so no cluster will ever mirror its import jobs for the secondaries to commit; "+
			"remove secondaries, or set up replication first", strings.Join(addresses, ","))
	}
	if !hasSecondaries && replicating {
		if !has2PC {
			return fmt.Errorf("restore: bulk import is not supported on a replicating Milvus 2.6 cluster; " +
				"use `restore secondary` to seed a secondary, or remove the cluster from the replication topology first")
		}
		return fmt.Errorf("restore: the target is part of a replication topology, where Milvus " +
			"rejects auto-commit import jobs; configure secondaries with their REST addresses " +
			"so imports commit two-phase on all ends (the target also needs " +
			"dataCoord.import.enableInReplicatingCluster=true to accept import jobs at all)")
	}

	return nil
}

func (t *Task) restoreRBAC(ctx context.Context) error {
	if !t.args.Option.RestoreRBAC {
		t.logger.Info("skip restore RBAC")
		return nil
	}

	curRBAC, err := t.grpc.BackupRBAC(ctx)
	if err != nil {
		return fmt.Errorf("restore: get current rbac: %w", err)
	}

	users := conv.Users(t.args.Backup.GetRbacMeta().GetUsers(), curRBAC.GetRBACMeta().GetUsers())
	roles := conv.Roles(t.args.Backup.GetRbacMeta().GetRoles(), curRBAC.GetRBACMeta().GetRoles())
	grants := conv.Grants(t.args.Backup.GetRbacMeta().GetGrants(), curRBAC.GetRBACMeta().GetGrants())
	privilegeGroups := conv.PrivilegeGroups(t.args.Backup.GetRbacMeta().GetPrivilegeGroups(), curRBAC.GetRBACMeta().GetPrivilegeGroups())

	rbacMeta := &milvuspb.RBACMeta{
		Users:           users,
		Roles:           roles,
		Grants:          grants,
		PrivilegeGroups: privilegeGroups,
	}

	t.logger.Info("insert rbac to milvus",
		zap.Int("users", len(users)),
		zap.Int("roles", len(roles)),
		zap.Int("grants", len(grants)),
		zap.Int("privilege_groups", len(privilegeGroups)))

	if err := t.grpc.RestoreRBAC(ctx, rbacMeta); err != nil {
		return fmt.Errorf("restore: restore rbac: %w", err)
	}

	return nil
}

func (t *Task) runDBTasks(ctx context.Context, dbTasks []*databaseTask) error {
	t.logger.Info("start restore database")

	// if the database is existed, skip restore
	dbs, err := t.grpc.ListDatabases(ctx)
	if err != nil {
		return fmt.Errorf("restore: list databases %w", err)
	}
	t.logger.Debug("list databases", zap.Strings("databases", dbs))
	dbInTarget := lo.SliceToMap(dbs, func(db string) (string, struct{}) { return db, struct{}{} })

	for _, dbTask := range dbTasks {
		// We do not support db renaming yet.
		// The db in the source backup cannot be repeated,
		// so there is no need to deduplicate targetDBName.
		if _, ok := dbInTarget[dbTask.targetName]; ok {
			t.logger.Info("skip restore database", zap.String("db_name", dbTask.targetName))
			continue
		}

		if err := dbTask.Execute(ctx); err != nil {
			return fmt.Errorf("restore: restore database %w", err)
		}
		t.logger.Debug("finish restore database", zap.String("db_name", dbTask.targetName))
	}

	t.logger.Info("finish restore all database")

	return nil
}

// prepareDB create database if not exist, for restore collection task.
func (t *Task) prepareDB(ctx context.Context, collTargets []collTarget) error {
	dbInTarget, err := t.grpc.ListDatabases(ctx)
	if err != nil {
		return fmt.Errorf("restore: list databases %w", err)
	}

	dbs := make(map[string]struct{})
	for _, tgt := range collTargets {
		dbs[tgt.target.DBName()] = struct{}{}
	}
	dbsNeedToRestores := lo.Keys(dbs)

	dbNotInTarget := lo.Without(dbsNeedToRestores, dbInTarget...)
	for _, db := range dbNotInTarget {
		if err := t.grpc.CreateDatabase(ctx, db); err != nil {
			return fmt.Errorf("restore: create database %w", err)
		}
		t.logger.Info("create db done", zap.String("database", db))
	}

	return nil
}
