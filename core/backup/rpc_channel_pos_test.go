package backup

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func TestPlan_RPCChannelPOS(t *testing.T) {
	runPlan := func(t *testing.T, hasReplicate bool, cli *milvus.MockGrpc) *backuppb.BackupInfo {
		t.Helper()
		backupCli := newLocalTestClient(t)
		backupDir := t.TempDir() + "/"
		params := cfg.New()
		params.Milvus.Replicate.RPCChannelName.Val = "by-dev-replicate-msg"

		root, err := Plan(PlanArgs{
			TaskID: "task1",
			Option: Option{BackupName: "backup1"},
			Discovery: Discovery{
				Format:              meta.FormatBinlog,
				Strategy:            StrategyMetaOnly,
				HasReplicateMessage: hasReplicate,
			},
			BackupStorage: backupCli,
			BackupDir:     backupDir,
			Params:        params,
			newClients: func(context.Context) (*runtimeClients, error) {
				return &runtimeClients{grpc: cli, gcCtrl: &emptyGCCtrl{}}, nil
			},
		})
		require.NoError(t, err)
		tree, err := task.NewTree(root)
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		info, err := meta.Read(context.Background(), backupCli, backupDir)
		require.NoError(t, err)
		return info
	}

	t.Run("SkipWhenFeatureNotSupported", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, false, cli)
		assert.Nil(t, info.GetRpcChannelInfo())
	})

	t.Run("RecordsPositionWhenSupported", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().ReplicateMessage(mock.Anything, "by-dev-replicate-msg").Return("pos123", nil).Once()
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, true, cli)
		require.NotNil(t, info.GetRpcChannelInfo())
		assert.Equal(t, "by-dev-replicate-msg", info.GetRpcChannelInfo().GetName())
		assert.Equal(t, "pos123", info.GetRpcChannelInfo().GetPosition())
	})

	t.Run("SoftFailsWithWarningOnError", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().ReplicateMessage(mock.Anything, "by-dev-replicate-msg").Return("", errors.New("connection refused")).Once()
		cli.EXPECT().Close().Return(nil).Once()

		info := runPlan(t, true, cli)
		assert.Nil(t, info.GetRpcChannelInfo())
	})
}
