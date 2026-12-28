package app

import (
	"context"
	"errors"
	"fmt"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/l0compact"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// L0CompactSourceLabel is the root task label carrying the source backup name.
const L0CompactSourceLabel = l0compact.LabelSource

// L0CompactRequest describes one l0compact task. TaskID is the id the task
// registers under in the task manager; BackupName is the source backup;
// OutputName is the destination backup written with L0 segments folded.
type L0CompactRequest struct {
	TaskID     string
	BackupName string
	OutputName string
	Force      bool
}

// PlanL0Compact validates that the source backup's metadata is readable and
// that the destination is empty (unless Force is set), and builds the
// l0compact task tree without executing or registering it.
func PlanL0Compact(ctx context.Context, params *cfg.Config, req L0CompactRequest) (*task.Tree, error) {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}

	return planL0Compact(ctx, cli, params.Backup.Storage.RootPath.Val, req)
}

// StartL0Compact validates that the source backup's metadata is readable and
// that the destination is empty (unless Force is set), builds the l0compact
// task tree, and submits it to mgr. Admission runs on ctx; once submitted,
// compaction runs detached in mgr.
func StartL0Compact(ctx context.Context, params *cfg.Config, mgr *task.Manager, req L0CompactRequest) error {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return fmt.Errorf("app: %w", err)
	}

	return startL0Compact(ctx, mgr, cli, params.Backup.Storage.BucketName.Val, params.Backup.Storage.RootPath.Val, req)
}

func planL0Compact(ctx context.Context, cli storage.Client, rootPath string, req L0CompactRequest) (*task.Tree, error) {
	if req.BackupName == "" || req.OutputName == "" {
		return nil, errors.New("app: backup name and output name are required")
	}
	if req.BackupName == req.OutputName {
		return nil, errors.New("app: output name must differ from source backup name")
	}

	srcDir := mpath.BackupDir(rootPath, req.BackupName)
	dstDir := mpath.BackupDir(rootPath, req.OutputName)

	info, err := meta.Read(ctx, cli, srcDir)
	if err != nil {
		return nil, fmt.Errorf("app: read source backup info: %w", err)
	}

	nonEmpty := false
	for _, err := range cli.NewObjectIter(ctx, dstDir, true) {
		if err != nil {
			return nil, fmt.Errorf("app: list dst dir: %w", err)
		}
		nonEmpty = true
		break
	}
	if nonEmpty && !req.Force {
		return nil, fmt.Errorf("app: destination %s is not empty; choose a fresh output or use --force", dstDir)
	}

	tree, err := task.NewTree(l0compact.Plan(l0compact.PlanArgs{
		BackupName: req.BackupName,
		OutputName: req.OutputName,
		Cli:        cli,
		SrcDir:     srcDir,
		DstDir:     dstDir,
		Info:       info,
		ClearDst:   nonEmpty && req.Force,
	}))
	if err != nil {
		return nil, fmt.Errorf("app: build l0compact task tree: %w", err)
	}

	return tree, nil
}

func startL0Compact(ctx context.Context, mgr *task.Manager, cli storage.Client, bucketName, rootPath string, req L0CompactRequest) error {
	tree, err := planL0Compact(ctx, cli, rootPath, req)
	if err != nil {
		return err
	}

	exclusiveKey := l0CompactExclusiveKey(bucketName, rootPath, req.OutputName)
	if err := mgr.Submit(req.TaskID, tree, task.WithExclusiveKey(exclusiveKey)); err != nil {
		return fmt.Errorf("app: submit l0compact task: %w", err)
	}

	return nil
}

// HasL0 reports whether the named backup contains any collection-level or
// partition-level L0 segments.
func HasL0(ctx context.Context, params *cfg.Config, backupName string) (bool, error) {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return false, fmt.Errorf("app: %w", err)
	}

	info, err := meta.Read(ctx, cli, mpath.BackupDir(params.Backup.Storage.RootPath.Val, backupName))
	if err != nil {
		return false, fmt.Errorf("app: read backup info: %w", err)
	}

	return l0compact.HasL0(info), nil
}

// L0CompactOutputExists reports whether a completed backup named outputName
// already has readable metadata under params' backup storage.
func L0CompactOutputExists(ctx context.Context, params *cfg.Config, outputName string) (bool, error) {
	cli, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return false, fmt.Errorf("app: %w", err)
	}

	backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, outputName)
	exist, err := meta.Exist(ctx, cli, backupDir)
	if err != nil {
		return false, fmt.Errorf("app: check output exist: %w", err)
	}
	if !exist {
		return false, nil
	}

	info, err := meta.Read(ctx, cli, backupDir)
	if err != nil {
		return false, fmt.Errorf("app: read output info: %w", err)
	}
	return info.GetName() == outputName, nil
}

func l0CompactExclusiveKey(bucket, rootPath, outputName string) string {
	return "l0compact:" + bucket + "\x00" + rootPath + "\x00" + outputName
}
