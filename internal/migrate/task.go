package migrate

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/task"
)

var (
	_ task.Executor = (*applyVolumeTask)(nil)
	_ task.Executor = (*uploadTask)(nil)
	_ task.Metered  = (*uploadTask)(nil)
	_ task.Executor = (*startMigrateTask)(nil)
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

type uploadTask struct {
	logger    *zap.Logger
	src       storage.Client
	srcPrefix string
	sem       *semaphore.Weighted
	staging   task.SlotReader[stagingTarget]

	copyTask   atomic.Pointer[storage.CopyPrefixTask]
	discovered atomic.Int64
	stage      atomic.Uint32
}

func (t *uploadTask) Meter() task.Meter {
	var done int64
	if cp := t.copyTask.Load(); cp != nil {
		done = cp.Copied()
	}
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
	t.copyTask.Store(nil)
	t.discovered.Store(0)
	t.stage.Store(uint32(uploadStageListing))
}

func (t *uploadTask) Execute(ctx context.Context) error {
	t.reset()

	target, err := t.staging.Get()
	if err != nil {
		return fmt.Errorf("migrate: upload %w", err)
	}

	t.logger.Info("copy backup to cloud")
	cpTask := storage.NewCopyPrefixTask(storage.CopyPrefixOpt{
		Src:        t.src,
		Dest:       target.cli,
		SrcPrefix:  t.srcPrefix,
		DestPrefix: target.uploadPath,
		Sem:        t.sem,
		Streaming:  true,
	})
	t.copyTask.Store(cpTask)

	var expected map[string]int64
	g, subCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var scanErr error
		expected, scanErr = t.scanExpected(subCtx, target.uploadPath)
		return scanErr
	})
	g.Go(func() error {
		if err := cpTask.Execute(subCtx); err != nil {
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
		if attr.IsEmpty() && strings.HasSuffix(attr.Key, "/") {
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
}

// Plan builds the 3-leaf serial task node (apply-volume -> upload -> start-migrate)
// rooted at args.BackupName without performing any remote side effects.
func Plan(args PlanArgs) task.Node {
	logger := log.With(zap.String("task_id", args.TaskID))
	newStorage := args.newVolumeStorage
	if newStorage == nil {
		newStorage = newVolumeStorage
	}
	concurrency := max(args.Concurrency, 1)

	vol := newVolume(args.ClusterID, args.TaskID, args.CloudCli)
	staging := task.NewSlot[stagingTarget]("staging-volume")

	return task.Serial(args.BackupName,
		task.Leaf("apply-volume", &applyVolumeTask{
			vol:        vol,
			newStorage: newStorage,
			out:        staging.Writer(),
		}),
		task.Leaf("upload", &uploadTask{
			logger:    logger,
			src:       args.BackupStorage,
			srcPrefix: args.BackupDir,
			sem:       semaphore.NewWeighted(int64(concurrency)),
			staging:   staging.Reader(),
		}),
		task.Leaf("start-migrate", &startMigrateTask{
			logger:    logger,
			cloudCli:  args.CloudCli,
			clusterID: args.ClusterID,
			dataPath:  args.TaskID,
			staging:   staging.Reader(),
			jobIDOut:  args.JobIDOut,
		}),
	)
}
