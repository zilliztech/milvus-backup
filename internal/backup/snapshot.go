package backup

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/snapshotbundle"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// snapshotTarget says where a collection's bundle is written. Backup copies
// the snapshot files itself, so the target is just the bundle root: one key
// prefix in the backup storage, plus the same prefix as a URI on the storage
// service the server can reach — the identity the recorded metadata path is
// resolved against on restore.
type snapshotTarget struct {
	// dir is the bundle root as an object key prefix in the backup storage.
	dir string

	// rootURI is dir as a complete storage URI, reachable by the server.
	rootURI string
}

func newSnapshotTarget(milvusCfg, backupCfg storage.Config, backupDir string) (snapshotTarget, error) {
	dir := mpath.BackupBundleDir(backupDir)
	rootURI, err := storage.SnapshotStoreURI(milvusCfg, backupCfg, dir)
	if err != nil {
		return snapshotTarget{}, err
	}
	return snapshotTarget{dir: dir, rootURI: rootURI}, nil
}

var (
	_ task.Executor  = (*collSnapshotTask)(nil)
	_ task.Metered   = (*collSnapshotTask)(nil)
	_ task.Describer = (*collSnapshotTask)(nil)
)

type snapshotStage uint32

const (
	snapshotStageCreating snapshotStage = iota
	snapshotStageEnumerating
	snapshotStageCopying
	snapshotStageWritingBundle
)

func (s snapshotStage) phase() string {
	switch s {
	case snapshotStageCreating:
		return "creating snapshot"
	case snapshotStageEnumerating:
		return "enumerating files"
	case snapshotStageCopying:
		return "copying"
	case snapshotStageWritingBundle:
		return "writing bundle"
	default:
		return ""
	}
}

type collSnapshotTask struct {
	taskID string

	collRef      collref.Name
	snapshotName string
	target       snapshotTarget

	dropSnapshotIfExists bool

	milvusStorage  storage.Client
	milvusRootPath string
	backupStore    snapshotbundle.Store

	// exportNamespace isolates everything this task writes under the bundle
	// root, one random namespace per collection export — the same shape the
	// server's export flow gives each job.
	exportNamespace string
	exportDir       string
	exportRootURI   string

	copier     storage.Copier
	headSem    *semaphore.Weighted
	copied     atomic.Int64
	totalBytes atomic.Int64
	stage      atomic.Uint32

	clients     task.SlotReader[*runtimeClients]
	grpc        milvus.Grpc
	metaBuilder *metaBuilder

	logger *zap.Logger
}

func newCollSnapshotTask(collRef collref.Name, snapshotName string, target snapshotTarget, args collTaskArgs, dropSnapshotIfExists bool) *collSnapshotTask {
	return newCollSnapshotTaskWithNamespace(collRef, snapshotName, target, args, dropSnapshotIfExists, uuid.NewString())
}

func newCollSnapshotTaskWithNamespace(collRef collref.Name, snapshotName string, target snapshotTarget, args collTaskArgs, dropSnapshotIfExists bool, namespace string) *collSnapshotTask {
	return &collSnapshotTask{
		taskID:               args.TaskID,
		collRef:              collRef,
		snapshotName:         snapshotName,
		target:               target,
		dropSnapshotIfExists: dropSnapshotIfExists,
		milvusStorage:        args.MilvusStorage,
		milvusRootPath:       args.MilvusRootPath,
		backupStore:          snapshotbundle.NewStorageStore(args.BackupStorage),
		exportNamespace:      namespace,
		exportDir:            snapshotbundle.NamespaceBundleRoot(target.dir, namespace),
		exportRootURI:        target.rootURI + "/" + snapshotbundle.ExportNamespaceSubPath + "/" + namespace,
		copier:               args.Copier,
		headSem:              args.Throttling.HeadSem,
		clients:              args.Clients,
		metaBuilder:          args.MetaBuilder,
		logger: log.L().With(
			zap.String("task_id", args.TaskID),
			zap.String("coll", collRef.String()),
			zap.String("snapshot_name", snapshotName)),
	}
}

func (st *collSnapshotTask) Describe() string {
	return fmt.Sprintf("snapshot=%s", st.snapshotName)
}

func (st *collSnapshotTask) Meter() task.Meter {
	stage := snapshotStage(st.stage.Load())
	return task.Meter{
		Unit:       task.UnitBytes,
		Done:       st.copied.Load(),
		Total:      st.totalBytes.Load(),
		TotalExact: stage >= snapshotStageCopying,
		Phase:      stage.phase(),
	}
}

// Execute freezes the collection into a snapshot, copies its files into the
// backup directory through backup's own storage clients, and records where the
// bundle landed.
func (st *collSnapshotTask) Execute(ctx context.Context) error {
	st.copied.Store(0)
	st.totalBytes.Store(0)
	st.stage.Store(uint32(snapshotStageCreating))

	c, err := st.clients.Get()
	if err != nil {
		return fmt.Errorf("backup: %w", err)
	}
	st.grpc = c.grpc

	st.logger.Info("start to backup collection with snapshot")
	return st.execute(ctx)
}

func (st *collSnapshotTask) execute(ctx context.Context) error {
	// Registered before the create: the create call may land the snapshot server-side
	// and still return early on a canceled context, and only an already-registered
	// defer runs on that path. The server treats dropping an unknown snapshot name
	// as success, so the early registration is a no-op whenever the create failed
	// for real.
	defer st.dropSnapshot(ctx)

	// A same-name snapshot left by an earlier run of this backup that died
	// mid-flight refuses the create below until it is removed, so when asked,
	// drop it first. The server treats dropping an unknown snapshot name as
	// success, so on a clean cluster this is a no-op.
	if st.dropSnapshotIfExists {
		st.logger.Info("drop same-name snapshot before create")
		st.dropSnapshot(ctx)
	}

	// Compaction protection is left off: the snapshot holds its files against GC for
	// as long as it exists, and it exists only for this export.
	if err := st.grpc.CreateSnapshot(ctx, st.collRef.DBName(), st.collRef.CollName(), st.snapshotName, 0); err != nil {
		return fmt.Errorf("backup: create snapshot: %w", err)
	}
	// A snapshot pins its collection's files in Milvus until dropped, so both ends of
	// its lifetime are logged.
	st.logger.Info("snapshot created")

	st.stage.Store(uint32(snapshotStageEnumerating))

	// The snapshot's own boundary, read before the copy so a failed copy still
	// leaves nothing behind to interpret. S3Location points at the snapshot's
	// metadata JSON in the milvus bucket, which names every file the snapshot
	// references.
	desc, err := st.grpc.DescribeSnapshot(ctx, st.collRef.DBName(), st.collRef.CollName(), st.snapshotName)
	if err != nil {
		return fmt.Errorf("backup: describe snapshot: %w", err)
	}

	snapshot, err := snapshotbundle.LoadSnapshotData(
		ctx,
		snapshotbundle.NewStorageStore(st.milvusStorage),
		desc.GetS3Location(),
		true,
	)
	if err != nil {
		return fmt.Errorf("backup: load snapshot data: %w", err)
	}
	st.logger.Info("snapshot data loaded",
		zap.Int("segment_count", len(snapshot.Segments)),
		zap.Int("index_count", len(snapshot.Indexes)))

	files, err := st.enumerateBundleFiles(ctx, snapshot)
	if err != nil {
		return fmt.Errorf("backup: enumerate snapshot files: %w", err)
	}

	st.totalBytes.Store(files.totalBytes)
	st.stage.Store(uint32(snapshotStageCopying))

	// The copy itself logs nothing at info level — per-file output lives at
	// debug in the copier — so both ends of the batch are logged here.
	st.logger.Info("start to copy snapshot files",
		zap.Int("file_count", len(files.attrs)),
		zap.Int64("total_bytes", files.totalBytes))
	if err := st.copier.CopyObjects(ctx, files.attrs, storage.WithCopied(&st.copied)); err != nil {
		return fmt.Errorf("backup: copy snapshot files: %w", err)
	}
	st.logger.Info("copy snapshot files done")

	st.stage.Store(uint32(snapshotStageWritingBundle))
	_, metadataPath, err := st.writeBundle(ctx, snapshot, files)
	if err != nil {
		return err
	}

	snapshotBackup := &backuppb.SnapshotBackupInfo{
		MetadataPath: metadataPath,
		TotalFiles:   int64(len(files.attrs)),
		TotalBytes:   files.totalBytes,
	}
	if err := st.metaBuilder.addSnapshot(st.collRef, snapshotBackup, uint64(desc.GetCreateTs()), snapshot.Collection.GetSchema(), snapshot.Indexes); err != nil {
		return fmt.Errorf("backup: record snapshot bundle in meta: %w", err)
	}

	st.logger.Info("backup collection with snapshot done",
		zap.String("metadata_path", metadataPath),
		zap.Int64("total_files", snapshotBackup.GetTotalFiles()),
		zap.Int64("total_bytes", snapshotBackup.GetTotalBytes()))

	return nil
}

// writeBundle rewrites the snapshot's path references into the bundle and
// publishes the bundle metadata. The bundle root URI is the identity restore
// resolves the recorded path against, so it is embedded as the bundle's own
// location.
func (st *collSnapshotTask) writeBundle(ctx context.Context, snapshot *snapshotbundle.SnapshotData, files *bundleFileSet) (string, string, error) {
	_, metadataKey := snapshotbundle.GetSnapshotPaths(
		st.exportDir, snapshot.SnapshotInfo.GetCollectionId(), snapshot.SnapshotInfo.GetId())
	metadataPath := path.Join(mpath.BundleDirName, strings.TrimPrefix(metadataKey, st.target.dir+"/"))
	metadataURI := st.exportRootURI + "/" + strings.TrimPrefix(metadataKey, st.exportDir+"/")

	exported, err := snapshotbundle.RewriteSnapshotWithMapping(snapshot, files.mapping, st.exportDir, metadataURI)
	if err != nil {
		return "", "", fmt.Errorf("backup: rewrite snapshot paths: %w", err)
	}

	_, _, err = snapshotbundle.SaveBundle(
		ctx,
		st.backupStore,
		exported,
		st.exportDir,
		datapb.SnapshotLayout_SnapshotLayoutSelfContained,
	)
	if err != nil {
		return "", "", fmt.Errorf("backup: write bundle metadata: %w", err)
	}
	return metadataURI, metadataPath, nil
}

// dropSnapshot releases the snapshot once the task settles, whichever way it
// settles. The bundle is self-contained, so nothing that was backed up depends
// on the snapshot surviving — a snapshot left behind only holds its collection's
// files against GC.
func (st *collSnapshotTask) dropSnapshot(ctx context.Context) {
	// The task's own context may already be canceled by the failure that brought us
	// here, and the snapshot still has to go.
	ctx = context.WithoutCancel(ctx)

	if err := st.grpc.DropSnapshot(ctx, st.collRef.DBName(), st.collRef.CollName(), st.snapshotName); err != nil {
		// Nothing else can clean this up: the backup meta does not record snapshot names.
		st.logger.Error("could not drop snapshot, it holds its collection's files against gc until removed by hand",
			zap.String("snapshot_name", st.snapshotName),
			zap.Error(err))
		return
	}

	st.logger.Info("snapshot dropped")
}
