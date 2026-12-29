package create

import (
	"bytes"
	"context"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/core/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestCreateExplain(t *testing.T) {
	params := cfg.New()
	params.Backup.Concurrency.Collections.Val = 4
	params.Milvus.Etcd.RootPath.Val = "by-dev"

	backupStorage := storagetest.NewMockClient(t)
	backupStorage.EXPECT().Config().Return(storage.Config{
		Provider: cfg.ProviderS3,
		Bucket:   "backup-bucket",
	})

	var captured app.CreateBackupRequest
	o := options{
		planBackup: func(_ context.Context, p *cfg.Config, req app.CreateBackupRequest) (*task.Tree, error) {
			captured = req
			root, err := backup.Plan(backup.PlanArgs{
				Option: req.Option,
				Discovery: backup.Discovery{
					MilvusVersion: "2.6.0",
					Strategy:      req.Option.Strategy,
					DBNames:       []string{"default"},
					Collections:   []collref.Name{collref.New("default", "orders")},
				},
				BackupStorage: backupStorage,
				BackupDir:     "backup/b1/",
				Params:        p,
			})
			if err != nil {
				return nil, err
			}
			return task.NewTree(root)
		},
	}

	var stdout bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&stdout)
	o.addFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{"-n", "b1", "--for", "secondary", "--explain"}))

	require.NoError(t, o.complete())
	require.NoError(t, o.validate())
	require.NoError(t, o.run(cmd, params))

	assert.Equal(t, "b1", captured.Option.BackupName)
	assert.Equal(t, backup.StrategyBulkFlush, captured.Option.Strategy)
	assert.Equal(t, backup.FormatBinlog, captured.Option.Format)
	assert.True(t, captured.Option.BackupRBAC)
	assert.True(t, captured.Option.BackupIndexExtra)

	assert.Equal(t,
		"Backup [serial] (name=b1, format=binlog, strategy=bulk_flush)\n"+
			"├── [setup] Init Clients\n"+
			"├── Databases [serial]\n"+
			"│   └── DB: default\n"+
			"├── Collections [parallel]\n"+
			"│   ├── DDL [parallel] (concurrency=4)\n"+
			"│   │   └── Coll: default.orders\n"+
			"│   └── DML [serial]\n"+
			"│       ├── Flush All\n"+
			"│       └── Copy [parallel] (concurrency=4)\n"+
			"│           └── Coll: default.orders\n"+
			"├── RBAC\n"+
			"├── Index Extra (root=by-dev)\n"+
			"├── Dynamic Fields (root=by-dev)\n"+
			"├── Schema Versions (root=by-dev)\n"+
			"├── Write Meta (dest=s3://backup-bucket/backup/b1/)\n"+
			"└── [teardown] Close Clients\n",
		stdout.String(),
	)
}
