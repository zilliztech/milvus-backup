package backup

import (
	"context"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
)

func TestDatabaseTask_Execute(t *testing.T) {
	t.Run("SupportDescribeDatabase", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		manage := milvus.NewMockManage(t)

		cli.EXPECT().HasFeature(milvus.DescribeDatabase).Return(true).Once()
		cli.EXPECT().DescribeDatabase(mock.Anything, "db1").Return(&milvuspb.DescribeDatabaseResponse{
			DbID: 1,
			Properties: []*commonpb.KeyValuePair{
				{Key: "key1", Value: "value1"},
				{Key: "key2", Value: "value2"},
			},
		}, nil).Once()

		builder := newMetaBuilder("task1", "backup1")

		task := newDatabaseTask("backup1", "db1", testClientsSlot(&runtimeClients{grpc: cli, manage: manage}), builder)
		require.NoError(t, task.Execute(context.Background()))

		require.Len(t, builder.data.DatabaseBackups, 1)
		assert.Equal(t, int64(1), builder.data.DatabaseBackups[0].GetDbId())
		assert.Equal(t, "db1", builder.data.DatabaseBackups[0].GetDbName())
		assert.Len(t, builder.data.DatabaseBackups[0].GetProperties(), 2)
	})

	t.Run("NotSupportDescribeDatabase", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		manage := milvus.NewMockManage(t)

		cli.EXPECT().HasFeature(milvus.DescribeDatabase).Return(false).Once()

		builder := newMetaBuilder("task1", "backup1")

		task := newDatabaseTask("backup1", collref.DefaultDBName, testClientsSlot(&runtimeClients{grpc: cli, manage: manage}), builder)
		require.NoError(t, task.Execute(context.Background()))

		require.Len(t, builder.data.DatabaseBackups, 1)
		assert.Equal(t, int64(0), builder.data.DatabaseBackups[0].GetDbId())
		assert.Equal(t, collref.DefaultDBName, builder.data.DatabaseBackups[0].GetDbName())
		assert.Empty(t, builder.data.DatabaseBackups[0].GetProperties())
	})
}

func TestDatabaseTask_cipherEnabled(t *testing.T) {
	task := &databaseTask{}

	tests := []struct {
		name  string
		props []*backuppb.KeyValuePair
		want  bool
	}{
		{
			name: "BothExist",
			props: []*backuppb.KeyValuePair{
				{Key: _cipherEzIDKey, Value: "ez123"},
				{Key: _cipherKeyKey, Value: "key456"},
			},
			want: true,
		},
		{
			name:  "OnlyEzID",
			props: []*backuppb.KeyValuePair{{Key: _cipherEzIDKey, Value: "ez123"}},
			want:  false,
		},
		{
			name:  "OnlyKey",
			props: []*backuppb.KeyValuePair{{Key: _cipherKeyKey, Value: "key456"}},
			want:  false,
		},
		{
			name: "BothEmpty",
			props: []*backuppb.KeyValuePair{
				{Key: _cipherEzIDKey, Value: ""},
				{Key: _cipherKeyKey, Value: ""},
			},
			want: false,
		},
		{
			name:  "NotSet",
			props: []*backuppb.KeyValuePair{{Key: "other", Value: "true"}},
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, task.cipherEnabled(tt.props))
		})
	}
}
