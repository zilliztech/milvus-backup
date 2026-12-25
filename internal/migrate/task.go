package migrate

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/task"
)

var (
	_ task.Executor  = (*applyVolumeTask)(nil)
	_ task.Describer = (*applyVolumeTask)(nil)
	_ task.Executor  = (*uploadTask)(nil)
	_ task.Metered   = (*uploadTask)(nil)
	_ task.Describer = (*uploadTask)(nil)
	_ task.Executor  = (*startMigrateTask)(nil)
	_ task.Describer = (*startMigrateTask)(nil)
)

// stagingTarget carries the resolved cloud staging client and destination coordinates
// produced by apply-volume and consumed by upload and start-migrate.
type stagingTarget struct {
	cli        storage.Client
	uploadPath string
	volumeName string
}

type applyVolumeTask struct {
	vol        *volume
	newStorage volumeStorageFactory
	out        task.SlotWriter[stagingTarget]
}

func (t *applyVolumeTask) Describe() string {
	return fmt.Sprintf("cluster=%s", t.vol.clusterID)
}

func (t *applyVolumeTask) Execute(ctx context.Context) error {
	resp, err := t.vol.applyInitial(ctx)
	if err != nil {
		return fmt.Errorf("migrate: apply volume %w", err)
	}

	cli, err := t.newStorage(ctx, t.vol, resp)
	if err != nil {
		return fmt.Errorf("migrate: new volume storage %w", err)
	}

	t.out.Set(stagingTarget{
		cli:        cli,
		uploadPath: resp.UploadPath,
		volumeName: resp.VolumeName,
	})
	return nil
}

type uploadStage uint32

const (
	uploadStageListing uploadStage = iota
	uploadStageUploading
	uploadStageVerifying
)

func (s uploadStage) phase() string {
	switch s {
	case uploadStageListing:
		return "listing objects"
	case uploadStageUploading:
		return "uploading"
	case uploadStageVerifying:
		return "verifying"
	default:
		return ""
	}
}

type copierFactory func(src, dest storage.Client, opt storage.CopierOpt) (storage.Copier, error)

type uploadTask struct {
	logger      *zap.Logger
	src         storage.Client
	srcPrefix   string
	concurrency int
	newCopier   copierFactory
	staging     task.SlotReader[stagingTarget]

	copied     atomic.Int64
	discovered atomic.Int64
	stage      atomic.Uint32
}

func (t *uploadTask) Describe() string {
	src := storage.Location(t.src, t.srcPrefix)
	if t.concurrency > 0 {
		return fmt.Sprintf("src=%s, mode=%s, concurrency=%d", src, storage.CopyModeStreaming, t.concurrency)
	}
	return fmt.Sprintf("src=%s, mode=%s", src, storage.CopyModeStreaming)
}

func (t *uploadTask) Meter() task.Meter {
	done := t.copied.Load()
	stage := uploadStage(t.stage.Load())
	exact := stage >= uploadStageUploading
	total := max(t.discovered.Load(), done)

	return task.Meter{
		Unit:       task.UnitBytes,
		Done:       done,
		Total:      total,
		TotalExact: exact,
		Phase:      stage.phase(),
	}
}

func (t *uploadTask) reset() {
	t.copied.Store(0)
	t.discovered.Store(0)
	t.stage.Store(uint32(uploadStageListing))
}

func (t *uploadTask) Execute(ctx context.Context) error {
	t.reset()

	target, err := t.staging.Get()
	if err != nil {
		return fmt.Errorf("migrate: upload %w", err)
	}

	newCopier := t.newCopier
	if newCopier == nil {
		newCopier = storage.NewCopier
	}
	// The cloud staging volume uses Zilliz-owned temporary credentials that
	// cannot read the source bucket, so migration always streams through this
	// process.
	cp, err := newCopier(t.src, target.cli, storage.CopierOpt{
		Mode:        storage.CopyModeStreaming,
		Concurrency: t.concurrency,
	})
	if err != nil {
		return fmt.Errorf("migrate: new copier %w", err)
	}

	t.logger.Info("copy backup to cloud")
	var expected map[string]int64
	g, subCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var scanErr error
		expected, scanErr = t.scanExpected(subCtx, target.uploadPath)
		return scanErr
	})
	g.Go(func() error {
		if err := cp.CopyPrefix(subCtx, t.srcPrefix, target.uploadPath, storage.WithCopied(&t.copied)); err != nil {
			return fmt.Errorf("migrate: copy to cloud %w", err)
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}
	t.logger.Info("copy backup to cloud done")

	// The cloud staging volume only grants ListObject (no HeadObject/GetObject),
	// so verify the copy with a single recursive list instead of per-object head.
	t.stage.Store(uint32(uploadStageVerifying))
	verifyTask := storage.NewVerifyPrefixTask(storage.VerifyPrefixOpt{
		Cli:      target.cli,
		Prefix:   target.uploadPath,
		Expected: expected,
	})
	if err := verifyTask.Execute(ctx); err != nil {
		return fmt.Errorf("migrate: verify copy to cloud %w", err)
	}
	t.logger.Info("verify copy to cloud done")

	return nil
}

func (t *uploadTask) scanExpected(ctx context.Context, destPrefix string) (map[string]int64, error) {
	expected := make(map[string]int64)
	for attr, err := range t.src.NewObjectIter(ctx, t.srcPrefix, true) {
		if err != nil {
			return nil, fmt.Errorf("migrate: build expected %w", err)
		}
		if attr.IsDirPlaceholder() {
			continue
		}
		destKey := strings.Replace(attr.Key, t.srcPrefix, destPrefix, 1)
		expected[destKey] = attr.Length
		t.discovered.Add(attr.Length)
	}
	t.stage.Store(uint32(uploadStageUploading))
	return expected, nil
}

type startMigrateTask struct {
	logger    *zap.Logger
	cloudCli  cloud.Client
	clusterID string
	dataPath  string
	staging   task.SlotReader[stagingTarget]
	jobIDOut  task.SlotWriter[string]
}

func (t *startMigrateTask) Describe() string {
	return fmt.Sprintf("cluster=%s", t.clusterID)
}

func (t *startMigrateTask) Execute(ctx context.Context) error {
	target, err := t.staging.Get()
	if err != nil {
		return fmt.Errorf("migrate: start migrate %w", err)
	}

	src := cloud.Source{StageName: target.volumeName, DataPath: t.dataPath}
	dest := cloud.Destination{ClusterID: t.clusterID}

	t.logger.Info("trigger migrate job")
	jobID, err := t.cloudCli.Migrate(ctx, src, dest)
	if err != nil {
		return fmt.Errorf("migrate: start migrate %w", err)
	}
	t.logger.Info("trigger migrate job done", zap.String("job_id", jobID))
	t.jobIDOut.Set(jobID)

	return nil
}

// PlanArgs carries the dependencies needed to construct one migrate task plan.
type PlanArgs struct {
	TaskID        string
	BackupName    string
	ClusterID     string
	CloudCli      cloud.Client
	BackupStorage storage.Client
	BackupDir     string
	Concurrency   int
	JobIDOut      task.SlotWriter[string]

	newVolumeStorage volumeStorageFactory
	newCopier        copierFactory
}

// Plan builds the 3-leaf serial task node (apply-volume -> upload -> start-migrate)
// rooted at "migrate" without performing any remote side effects.
func Plan(args PlanArgs) task.Node {
	logger := log.With(zap.String("task_id", args.TaskID))
	newStorage := args.newVolumeStorage
	if newStorage == nil {
		newStorage = newVolumeStorage
	}

	vol := newVolume(args.ClusterID, args.TaskID, args.CloudCli)
	staging := task.NewSlot[stagingTarget]("staging-volume")

	return task.Serial("migrate",
		task.Leaf("apply-volume", &applyVolumeTask{
			vol:        vol,
			newStorage: newStorage,
			out:        staging.Writer(),
		}),
		task.Leaf("upload", &uploadTask{
			logger:      logger,
			src:         args.BackupStorage,
			srcPrefix:   args.BackupDir,
			concurrency: args.Concurrency,
			newCopier:   args.newCopier,
			staging:     staging.Reader(),
		}),
		task.Leaf("start-migrate", &startMigrateTask{
			logger:    logger,
			cloudCli:  args.CloudCli,
			clusterID: args.ClusterID,
			dataPath:  args.TaskID,
			staging:   staging.Reader(),
			jobIDOut:  args.JobIDOut,
		}),
	).WithDesc(fmt.Sprintf("backup=%s", args.BackupName))
}
