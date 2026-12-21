package app

import (
	"context"
	"fmt"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/migrate"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// MigrateRequest describes one migrate task. TaskID is the id the task
// registers under in the task manager; BackupName is the artifact it uploads;
// ClusterID is the Zilliz Cloud cluster the backup migrates to.
type MigrateRequest struct {
	TaskID     string
	BackupName string
	ClusterID  string
}

// StartMigrate validates that the backup artifact's metadata is readable,
// builds its migration task tree, and submits it to mgr. Admission runs on ctx
// so a wrong root path, corrupted backup, or canceled caller fails before any
// cloud staging volume is requested; once submitted, the migration runs
// detached in mgr and populates the returned SlotReader with the cloud job ID.
func StartMigrate(ctx context.Context, params *cfg.Config, mgr *task.Manager, req MigrateRequest) (task.SlotReader[string], error) {
	cloudCli := cloud.NewClient(params.Cloud.Endpoint.Val, params.Cloud.APIKey.Val)

	backupStorage, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return task.SlotReader[string]{}, fmt.Errorf("app: %w", err)
	}

	return startMigrate(ctx, mgr, cloudCli, backupStorage, params, req)
}

func startMigrate(ctx context.Context, mgr *task.Manager, cloudCli cloud.Client, backupStorage storage.Client, params *cfg.Config, req MigrateRequest) (task.SlotReader[string], error) {
	backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, req.BackupName)
	if _, err := meta.Read(ctx, backupStorage, backupDir); err != nil {
		return task.SlotReader[string]{}, fmt.Errorf("app: read backup info: %w", err)
	}

	cloudJobID := task.NewSlot[string]("cloud-job-id")
	tree, err := task.NewTree(migrate.Plan(migrate.PlanArgs{
		TaskID:        req.TaskID,
		BackupName:    req.BackupName,
		ClusterID:     req.ClusterID,
		CloudCli:      cloudCli,
		BackupStorage: backupStorage,
		BackupDir:     backupDir,
		Concurrency:   params.Transfer.Concurrency.Val,
		JobIDOut:      cloudJobID.Writer(),
	}))
	if err != nil {
		return task.SlotReader[string]{}, fmt.Errorf("app: build migrate task tree: %w", err)
	}

	if err := mgr.Submit(req.TaskID, tree, task.WithExclusiveKey("backup:"+req.BackupName)); err != nil {
		return task.SlotReader[string]{}, fmt.Errorf("app: submit migrate task: %w", err)
	}

	return cloudJobID.Reader(), nil
}
