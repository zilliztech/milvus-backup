package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/zilliztech/milvus-backup/core/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// ErrStorageNotReady means storage admission failed before a task was submitted.
// Transports may ask the caller to retry the same create request.
var ErrStorageNotReady = errors.New("storage not ready")

const createStoragePreflightTimeout = 10 * time.Second

func backupCreateAlias(name string) string {
	return "backup_create:" + name
}

type (
	discoverBackupFunc func(ctx context.Context, params *cfg.Config, opt backup.Option) (backup.Discovery, error)
	planBackupFunc     func(args backup.PlanArgs) (task.Node, error)
)

// CreateBackupRequest describes one backup task. It is the transport-neutral
// whole of what the action accepts: both transports derive the task id from
// their request-id conventions and parse their own input format into Option
// before calling.
type CreateBackupRequest struct {
	// TaskID is the id the task registers under in the task manager.
	TaskID string

	// Option carries the parsed backup parameters: the artifact name the task
	// registers under, strategy, format, collection filter, GC pause and the
	// like. Option.BackupName is also the key the task is visible under to
	// the task APIs, so it must be the one name the transport validated.
	Option backup.Option
}

// PlanCreateBackup runs read-only storage checks and Milvus discovery and
// builds the backup task tree without creating buckets, modifying storage, or
// submitting the task to a manager.
func PlanCreateBackup(ctx context.Context, params *cfg.Config, req CreateBackupRequest) (*task.Tree, error) {
	backupStorage, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}

	milvusStorage, err := storage.NewMilvusStorage(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("app: %w", err)
	}

	return planCreateBackup(ctx, params, milvusStorage, backupStorage, backup.Discover, backup.Plan, req)
}

// StartCreateBackup validates storage admission, discovers target databases and
// collections, builds the backup task tree, and submits it to mgr. Admission
// runs on ctx so unreachable storage, an existing artifact directory, or a
// duplicate live backup fails immediately before any task runs; once submitted,
// the backup runs detached in mgr.
func StartCreateBackup(ctx context.Context, params *cfg.Config, mgr *task.Manager, req CreateBackupRequest) error {
	backupStorage, err := storage.NewBackupStorage(ctx, params)
	if err != nil {
		return fmt.Errorf("app: %w", err)
	}

	milvusStorage, err := storage.NewMilvusStorage(ctx, params)
	if err != nil {
		return fmt.Errorf("app: %w", err)
	}

	return startCreateBackup(ctx, params, mgr, milvusStorage, backupStorage, backup.Discover, backup.Plan, req)
}

func planCreateBackup(
	ctx context.Context,
	params *cfg.Config,
	milvusStorage, backupStorage storage.Client,
	discoverFn discoverBackupFunc,
	planFn planBackupFunc,
	req CreateBackupRequest,
) (*task.Tree, error) {
	return buildCreateBackupTree(ctx, params, milvusStorage, backupStorage, discoverFn, planFn, req, false)
}

func startCreateBackup(
	ctx context.Context,
	params *cfg.Config,
	mgr *task.Manager,
	milvusStorage, backupStorage storage.Client,
	discoverFn discoverBackupFunc,
	planFn planBackupFunc,
	req CreateBackupRequest,
) error {
	tree, err := buildCreateBackupTree(ctx, params, milvusStorage, backupStorage, discoverFn, planFn, req, true)
	if err != nil {
		return err
	}

	if err := mgr.Submit(req.TaskID, tree,
		task.WithExclusiveKey("backup:"+req.Option.BackupName),
		task.WithAlias(backupCreateAlias(req.Option.BackupName)),
	); err != nil {
		return fmt.Errorf("app: submit backup task: %w", err)
	}

	return nil
}

func buildCreateBackupTree(
	ctx context.Context,
	params *cfg.Config,
	milvusStorage, backupStorage storage.Client,
	discoverFn discoverBackupFunc,
	planFn planBackupFunc,
	req CreateBackupRequest,
	ensureBucket bool,
) (*task.Tree, error) {
	if err := preflightSourceStorage(ctx, params, milvusStorage, req.Option.Strategy); err != nil {
		return nil, err
	}

	backupRoot := mpath.BackupRootDir(params.Backup.Storage.RootPath.Val)
	// A per-call root path is the transport forking the config, not a field of
	// the request: the artifact directory resolves from the config as given.
	backupDir := mpath.BackupDir(params.Backup.Storage.RootPath.Val, req.Option.BackupName)
	if ensureBucket {
		if err := storage.CreateBucketIfNotExist(ctx, backupStorage, backupRoot); err != nil {
			return nil, fmt.Errorf("app: ensure backup bucket: %w", err)
		}
		if err := preflightBackupDir(ctx, backupStorage, backupDir, req.Option.BackupName); err != nil {
			return nil, err
		}
	} else {
		exist, err := backupStorage.BucketExist(ctx, backupRoot)
		if err != nil {
			return nil, fmt.Errorf("app: check backup bucket: %w", err)
		}
		if exist {
			if err := preflightBackupDir(ctx, backupStorage, backupDir, req.Option.BackupName); err != nil {
				return nil, err
			}
		}
	}

	var copier storage.Copier
	if req.Option.Strategy != backup.StrategyMetaOnly {
		var err error
		copier, err = newBackupCopier(params, milvusStorage, backupStorage)
		if err != nil {
			return nil, err
		}
	}

	discovery, err := discoverFn(ctx, params, req.Option)
	if err != nil {
		return nil, fmt.Errorf("app: discover backup: %w", err)
	}

	root, err := planFn(backup.PlanArgs{
		TaskID:        req.TaskID,
		Option:        req.Option,
		Discovery:     discovery,
		MilvusStorage: milvusStorage,
		BackupStorage: backupStorage,
		BackupDir:     backupDir,
		Copier:        copier,
		Params:        params,
	})
	if err != nil {
		return nil, fmt.Errorf("app: plan backup: %w", err)
	}

	tree, err := task.NewTree(root)
	if err != nil {
		return nil, fmt.Errorf("app: build backup task tree: %w", err)
	}

	return tree, nil
}

func newBackupCopier(params *cfg.Config, milvusStorage, backupStorage storage.Client) (storage.Copier, error) {
	opt, err := storage.NewCopierOpt(params.Transfer)
	if err != nil {
		return nil, fmt.Errorf("app: parse transfer mode: %w", err)
	}

	copier, err := storage.NewCopier(milvusStorage, backupStorage, opt)
	if err != nil {
		return nil, fmt.Errorf("app: create storage copier: %w", err)
	}

	return copier, nil
}

func preflightSourceStorage(ctx context.Context, params *cfg.Config, milvusStorage storage.Client, strategy backup.Strategy) error {
	if strategy == backup.StrategyMetaOnly {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, createStoragePreflightTimeout)
	defer cancel()
	prefix := mpath.MilvusInsertLogDir(params.Milvus.Storage.RootPath.Val)
	// The sequence lists lazily: the range itself is what sends the request,
	// so one iteration is the least work that proves access; an empty result
	// also means the request succeeded. A yield that races context
	// cancellation still counts: an object came back, so access is real.
	for _, err := range milvusStorage.NewObjectIter(ctx, prefix, true) {
		if err != nil {
			conf := milvusStorage.Config()
			return fmt.Errorf("app: %w: source list preflight failed (provider=%s, endpoint=%s, bucket=%s, prefix=%s): %w",
				ErrStorageNotReady, conf.Provider, conf.Endpoint, conf.Bucket, prefix, err)
		}
		// One listed object proves access; returning here stops the listing
		// through the sequence itself.
		return nil
	}
	return nil
}

// preflightBackupDir refuses an artifact directory that already holds a
// backup. It is admission, not a task step: a name that cannot be written is
// the caller's immediate answer, not a failure recorded on a task that is
// already running.
func preflightBackupDir(ctx context.Context, backupStorage storage.Client, backupDir, backupName string) error {
	ctx, cancel := context.WithTimeout(ctx, createStoragePreflightTimeout)
	defer cancel()
	exist, err := storage.Exist(ctx, backupStorage, backupDir)
	if err != nil {
		conf := backupStorage.Config()
		return fmt.Errorf("app: %w: backup dir preflight failed (provider=%s, endpoint=%s, bucket=%s, prefix=%s): %w",
			ErrStorageNotReady, conf.Provider, conf.Endpoint, conf.Bucket, backupDir, err)
	}
	if exist {
		return fmt.Errorf("app: backup with name %s already exist", backupName)
	}
	return nil
}
