package backup

import (
	"context"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/meta"
)

func TestDiscoverInitClientFailure(t *testing.T) {
	params := cfg.New()
	params.Milvus.Grpc.TLSMode.Val = cfg.TLSMutual

	_, err := Discover(context.Background(), params, Option{})
	assert.ErrorContains(t, err, "client: load client cert")
}

func TestDiscover(t *testing.T) {
	ctx := context.Background()

	t.Run("ResolvesMultiDBAndExcludesExternalCollections", func(t *testing.T) {
		externalResp := &milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{Name: "id", ExternalField: "id"},
			}},
		}
		normalResp := &milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{Name: "id"},
			}},
		}

		mockGrpc := milvus.NewMockGrpc(t)
		mockGrpc.EXPECT().GetVersion(ctx).Return("2.6.0", nil).Once()
		mockGrpc.EXPECT().HasFeature(milvus.Snapshot).Return(false).Once()
		mockGrpc.EXPECT().HasFeature(milvus.FlushAll).Return(true).Once()
		mockGrpc.EXPECT().HasFeature(milvus.MultiDatabase).Return(true).Once()
		mockGrpc.EXPECT().ListDatabases(ctx).Return([]string{"db1", "db2"}, nil).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "db1").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll1", "ext1"},
		}, nil).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "db2").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll2"},
		}, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, collref.New("db1", "coll1")).Return(normalResp, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, collref.New("db1", "ext1")).Return(externalResp, nil).Once()
		mockGrpc.EXPECT().DescribeCollection(ctx, collref.New("db2", "coll2")).Return(normalResp, nil).Once()
		mockGrpc.EXPECT().HasFeature(milvus.ReplicateMessage).Return(false).Once()

		got, err := discoverWithGrpc(ctx, mockGrpc, Option{Filter: filter.Spec{}}, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, "2.6.0", got.MilvusVersion)
		assert.Equal(t, meta.FormatBinlog, got.Format)
		assert.Equal(t, StrategyBulkFlush, got.Strategy)
		assert.ElementsMatch(t, []string{"db1", "db2"}, got.DBNames)
		assert.Equal(t, []collref.Name{
			collref.New("db1", "coll1"),
			collref.New("db2", "coll2"),
		}, got.Collections)
	})

	t.Run("SingleDBAndTargetedFilter", func(t *testing.T) {
		mockGrpc := milvus.NewMockGrpc(t)
		mockGrpc.EXPECT().HasFeature(milvus.MultiDatabase).Return(false).Once()
		mockGrpc.EXPECT().ListCollections(ctx, "default").Return(&milvuspb.ShowCollectionsResponse{
			CollectionNames: []string{"coll1"},
		}, nil).Once()

		dbs, colls, err := listDBAndNames(ctx, mockGrpc, filter.Spec{}, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, []string{"default"}, dbs)
		assert.Equal(t, []collref.Name{collref.New("default", "coll1")}, colls)

		spec, err := filter.Parse("db1.coll1")
		require.NoError(t, err)
		dbs, colls, err = listDBAndNames(ctx, milvus.NewMockGrpc(t), spec, zap.NewNop())
		require.NoError(t, err)
		assert.Equal(t, []string{"db1"}, dbs)
		assert.Equal(t, []collref.Name{collref.New("db1", "coll1")}, colls)
	})

	t.Run("ResolveFormat", func(t *testing.T) {
		cases := []struct {
			name      string
			format    Format
			snapshot  bool
			want      string
			wantError string
		}{
			{name: "AutoOn3_0", format: FormatAuto, snapshot: true, want: meta.FormatSnapshot},
			{name: "AutoOnOld", format: FormatAuto, want: meta.FormatBinlog},
			{name: "SnapshotOn3_0", format: FormatSnapshot, snapshot: true, want: meta.FormatSnapshot},
			{name: "SnapshotOnOldFails", format: FormatSnapshot, wantError: "snapshot format needs a milvus 3.0 or newer server"},
			{name: "BinlogPinned", format: FormatBinlog, want: meta.FormatBinlog},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mockGrpc := milvus.NewMockGrpc(t)
				if tc.format != FormatBinlog {
					mockGrpc.EXPECT().HasFeature(milvus.Snapshot).Return(tc.snapshot).Once()
				}
				got, err := resolveFormat(mockGrpc, tc.format)
				if tc.wantError != "" {
					assert.ErrorContains(t, err, tc.wantError)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tc.want, got)
			})
		}
	})
}
