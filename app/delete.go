package app

import (
	"context"
	"fmt"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// DeleteBackupRequest describes one delete task. TaskID is the id the task
// registers under in the task manager; BackupName is the artifact it removes.
type DeleteBackupRequest struct {
	TaskID     string
	BackupName string
}

// StartDelete validates that the backup artifact's metadata is readable, builds
// its deletion task tree, and submits it to mgr. Admission runs on ctx so a
// wrong root path, corrupted backup, or canceled caller fails before anything
// under the prefix is touched; once submitted, the deletion runs detached in
// mgr.
func StartDelete(ctx context.Context, params *cfg.Config, mgr *task.Manager, req DeleteBackupRequest) error {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return fmt.Errorf("app: %w", err)
	}

	return startDelete(ctx, mgr, cli, params.Backup.Storage.RootPath.Val, req)
}

func startDelete(ctx context.Context, mgr *task.Manager, cli storage.Client, rootPath string, req DeleteBackupRequest) error {
	backupDir := mpath.BackupDir(rootPath, req.BackupName)
	if _, err := meta.Read(ctx, cli, backupDir); err != nil {
		return fmt.Errorf("app: read backup info: %w", err)
	}

	tree, err := task.NewTree(storage.DeletePrefixPlan(req.BackupName, storage.DeletePrefixOpt{
		Cli:    cli,
		Prefix: backupDir,
	}))
	if err != nil {
		return fmt.Errorf("app: build delete task tree: %w", err)
	}

	if err := mgr.Submit(req.TaskID, tree, task.WithExclusiveKey("backup:"+req.BackupName)); err != nil {
		return fmt.Errorf("app: submit delete task: %w", err)
	}

	return nil
}
