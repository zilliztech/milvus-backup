package app

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/tasktree"
)

// DeleteBackupRequest describes one delete job. TaskID is the id the job
// registers under in the job store; BackupName is the artifact it removes.
type DeleteBackupRequest struct {
	TaskID     string
	BackupName string
}

// DeleteJob is one registered delete-backup run — the delete counterpart of
// BackupJob. Registering (NewDeleteJob) is synchronous and proves the
// artifact's meta is readable: a delete that cannot prove what it is
// deleting is refused, so a wrong root path or a corrupted backup is the
// caller's immediate answer instead of wiping whatever prefix happens to sit
// under the path.
type DeleteJob struct {
	store     *jobstate.Store
	taskID    string
	backupDir string
	tree      *tasktree.Tree

	// done closes when the run settles. Wait selects on it, so the caller
	// learns the outcome without polling the job store.
	done chan struct{}
}

// NewDeleteJob creates the backup storage client from the config and
// registers the job. The client is created per call; sharing one across
// calls is a lifecycle decision this layer deliberately does not make.
func NewDeleteJob(ctx context.Context, params *cfg.Config, store *jobstate.Store, req DeleteBackupRequest) (*DeleteJob, error) {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}

	return newDeleteJob(ctx, store, cli, params.Backup.Storage.RootPath.Val, req)
}

// newDeleteJob is NewDeleteJob with the storage client injected, so tests
// exercise admission and registration without real storage behind the client.
func newDeleteJob(ctx context.Context, store *jobstate.Store, cli storage.Client, rootPath string, req DeleteBackupRequest) (*DeleteJob, error) {
	backupDir := mpath.BackupDir(rootPath, req.BackupName)
	if _, err := meta.Read(ctx, cli, backupDir); err != nil {
		return nil, fmt.Errorf("app: read backup info: %w", err)
	}

	tree, err := tasktree.New(storage.DeletePrefixPlan("delete", storage.DeletePrefixOpt{
		Cli:    cli,
		Prefix: backupDir,
	}))
	if err != nil {
		return nil, fmt.Errorf("app: build delete task tree: %w", err)
	}

	if err := store.AddDeleteTask(req.TaskID, req.BackupName, tree); err != nil {
		return nil, fmt.Errorf("app: register delete task: %w", err)
	}

	return &DeleteJob{
		store:     store,
		taskID:    req.TaskID,
		backupDir: backupDir,
		tree:      tree,
		done:      make(chan struct{}),
	}, nil
}

// Run releases the job into the background and answers nothing: once the job
// is released there is nobody on the call path who could act on an error, so
// the outcome lives only in the job store, where Wait and the future async
// API read it.
func (j *DeleteJob) Run(ctx context.Context) {
	go j.run(ctx)
}

func (j *DeleteJob) run(ctx context.Context) {
	defer close(j.done)

	log.Info("start delete backup", zap.String("backup_dir", j.backupDir))
	start := time.Now()

	if err := j.tree.Run(ctx); err != nil {
		log.Error("delete backup fail", zap.String("backup_dir", j.backupDir), zap.Error(err))
		return
	}

	log.Info("delete backup done", zap.String("backup_dir", j.backupDir), zap.Duration("cost", time.Since(start)))
}

// Wait blocks until a Run settles and answers with the final status. It is
// only meaningful after Run; waiting on a job that was never started blocks
// until the context is done.
func (j *DeleteJob) Wait(ctx context.Context) (jobstate.DeleteStatus, error) {
	select {
	case <-ctx.Done():
		return jobstate.DeleteStatus{}, ctx.Err()
	case <-j.done:
		return j.store.GetDeleteTask(j.taskID)
	}
}
