package restore

import (
	"context"
	"errors"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
)

func newTestCollDDLTask() *collDDLTask {
	return &collDDLTask{logger: zap.NewNop(), option: &Option{}}
}

func newResumeDDLTask(t *testing.T, opt *Option, backup *backuppb.CollectionBackupInfo) (*collDDLTask, *milvus.MockGrpc, *jobstate.RestoreCollDDLTracker) {
	t.Helper()
	cli := milvus.NewMockGrpc(t)
	target := collref.New("db", "coll")
	restoreTracker, err := jobstate.NewStore().AddRestoreTask("restore", opt.EnableResume)
	require.NoError(t, err)
	tracker := restoreTracker.NewCollTracker(target, 0).DDL()
	if backup == nil {
		backup = &backuppb.CollectionBackupInfo{}
	}
	ddl := newCollDDLTask("restore", opt, CollOverride{}, backup, target, cli, tracker)
	return ddl, cli, tracker
}

func TestCollDDLTask_shardNum(t *testing.T) {
	for _, tc := range []struct {
		name        string
		maxShardNum int32
		override    int32
		want        int32
	}{
		{name: "Normal", want: 10},
		{name: "OverwriteByRequest", maxShardNum: 5, want: 5},
		{name: "OverwriteByCollOverride", override: 3, want: 3},
		{name: "CollOverrideTakesPriorityOverMaxShardNum", maxShardNum: 5, override: 8, want: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddlt := newTestCollDDLTask()
			ddlt.collBackup = &backuppb.CollectionBackupInfo{ShardsNum: 10}
			ddlt.option.MaxShardNum = tc.maxShardNum
			ddlt.collOverride = CollOverride{ShardNum: tc.override}
			assert.Equal(t, tc.want, ddlt.shardNum())
		})
	}
}

func TestCollDDLTask_fields(t *testing.T) {
	t.Run("WithDynamicField", func(t *testing.T) {
		ddlt := newTestCollDDLTask()

		ddlt.collBackup = &backuppb.CollectionBackupInfo{
			Schema: &backuppb.CollectionSchema{
				Fields: []*backuppb.FieldSchema{
					{Name: "field1", FieldID: common.StartOfUserFieldID},
					{Name: "field2", FieldID: common.StartOfUserFieldID + 1},
					{Name: "field3", FieldID: common.StartOfUserFieldID + 2},
					// $meta field's field id is common.StartOfUserFieldID + 3
					{Name: "field4", FieldID: common.StartOfUserFieldID + 4},
					{Name: "field5", FieldID: common.StartOfUserFieldID + 5},
				},
				EnableDynamicField: true,
			},
		}

		createFields, addFields, err := ddlt.fields()
		require.NoError(t, err)
		require.Len(t, createFields, 3)
		require.Len(t, addFields, 2)

		assert.Equal(t, "field1", createFields[0].GetName())
		assert.Equal(t, "field2", createFields[1].GetName())
		assert.Equal(t, "field3", createFields[2].GetName())
		assert.Equal(t, "field4", addFields[0].GetName())
		assert.Equal(t, "field5", addFields[1].GetName())
	})

	t.Run("WithoutDynamicField", func(t *testing.T) {
		ddlt := newTestCollDDLTask()

		ddlt.collBackup = &backuppb.CollectionBackupInfo{
			Schema: &backuppb.CollectionSchema{
				Fields: []*backuppb.FieldSchema{
					{Name: "field1", FieldID: common.StartOfUserFieldID},
					{Name: "field2", FieldID: common.StartOfUserFieldID + 1},
				},
				EnableDynamicField: false,
			},
		}

		createFields, addFields, err := ddlt.fields()
		require.NoError(t, err)
		require.Len(t, createFields, 2)
		assert.Empty(t, addFields)

		assert.Equal(t, "field1", createFields[0].GetName())
		assert.Equal(t, "field2", createFields[1].GetName())
	})
}

func TestCollDDLTask_properties(t *testing.T) {
	for _, tc := range []struct {
		name        string
		hasFuncs    bool
		hasFeature  bool
		wantDisable bool
	}{
		{name: "NoFunctions"},
		{name: "NotSupportFuncRuntimeCheck", hasFuncs: true, hasFeature: false},
		{name: "SupportFuncRuntimeCheck", hasFuncs: true, hasFeature: true, wantDisable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddlt := newTestCollDDLTask()
			schema := &backuppb.CollectionSchema{
				Properties: []*backuppb.KeyValuePair{{Key: "key", Value: "val"}},
			}
			if tc.hasFuncs {
				schema.Functions = []*backuppb.FunctionSchema{{Name: "func", InputFieldNames: []string{"hello"}}}
				grpcCli := milvus.NewMockGrpc(t)
				grpcCli.EXPECT().HasFeature(milvus.FuncRuntimeCheck).Return(tc.hasFeature).Once()
				ddlt.grpcCli = grpcCli
			}
			ddlt.collBackup = &backuppb.CollectionBackupInfo{Schema: schema}

			props := ddlt.properties()
			if tc.wantDisable {
				require.Len(t, props, 2)
				assert.Equal(t, common.DisableFuncRuntimeCheck, props[1].GetKey())
				assert.Equal(t, "true", props[1].GetValue())
			} else {
				require.Len(t, props, 1)
			}
			assert.Equal(t, "key", props[0].GetKey())
			assert.Equal(t, "val", props[0].GetValue())
		})
	}
}

func TestCollDDLTask_restoreFuncRuntimeCheck(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hasFuncs   bool
		hasFeature bool
		props      []*backuppb.KeyValuePair
		wantAlter  bool
	}{
		{name: "NoFunctions"},
		{name: "NotSupportFuncRuntimeCheck", hasFuncs: true, hasFeature: false},
		{
			name:       "SupportFuncRuntimeCheckAndOriginalDisabled",
			hasFuncs:   true,
			hasFeature: true,
			props:      []*backuppb.KeyValuePair{{Key: "disable_func_runtime_check", Value: "true"}},
		},
		{
			name:       "SupportFuncRuntimeCheckAndNoOriginalValue",
			hasFuncs:   true,
			hasFeature: true,
			props:      []*backuppb.KeyValuePair{{Key: "key", Value: "val"}},
			wantAlter:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddlt := newTestCollDDLTask()
			ddlt.target = collref.New("db1", "coll1")
			if tc.hasFuncs {
				grpcCli := milvus.NewMockGrpc(t)
				grpcCli.EXPECT().HasFeature(milvus.FuncRuntimeCheck).Return(tc.hasFeature).Once()
				if tc.wantAlter {
					grpcCli.EXPECT().
						AlterCollection(mock.Anything, mock.Anything, mock.Anything).
						Return(nil).
						Run(func(_ context.Context, collRef collref.Name, properties []*commonpb.KeyValuePair) {
							require.Len(t, properties, 1)
							assert.Equal(t, "disable_func_runtime_check", properties[0].GetKey())
							assert.Equal(t, "false", properties[0].GetValue())
							assert.Equal(t, collref.New("db1", "coll1"), collRef)
						}).
						Once()
				}
				ddlt.grpcCli = grpcCli
				ddlt.collBackup = &backuppb.CollectionBackupInfo{
					Schema: &backuppb.CollectionSchema{
						Properties: tc.props,
						Functions:  []*backuppb.FunctionSchema{{Name: "func", InputFieldNames: []string{"hello"}}},
					},
				}
			}

			assert.NoError(t, ddlt.restoreFuncRuntimeCheck(t.Context()))
		})
	}
}

func TestCollDDLTask_createColl(t *testing.T) {
	ct := newTestCollDDLTask()
	ct.target = collref.New("db1", "coll1")
	restoreTracker, addErr := jobstate.NewStore().AddRestoreTask("job", false)
	require.NoError(t, addErr)
	ct.tracker = restoreTracker.NewCollTracker(ct.target, 0).DDL()
	ct.collBackup = &backuppb.CollectionBackupInfo{
		Schema: &backuppb.CollectionSchema{
			Fields: []*backuppb.FieldSchema{{
				FieldID:      common.StartOfUserFieldID,
				Name:         "field",
				DataType:     backuppb.DataType_Int64,
				IsPrimaryKey: true,
			}},
			Properties:         []*backuppb.KeyValuePair{{Key: "key", Value: "val"}},
			Functions:          []*backuppb.FunctionSchema{{Name: "func", InputFieldNames: []string{"hello"}}},
			EnableDynamicField: true,
			AutoID:             true,
			Description:        "desc",
		},
		ShardsNum:        10,
		ConsistencyLevel: backuppb.ConsistencyLevel_Bounded,
		PartitionBackups: []*backuppb.PartitionBackupInfo{{PartitionName: "part1"}},
		Properties:       []*backuppb.KeyValuePair{{Key: "key1", Value: "val1"}},
	}

	cli := milvus.NewMockGrpc(t)
	cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(nil).Once().Run(func(args mock.Arguments) {
		coll := args[1].(milvus.CreateCollectionInput)
		assert.Equal(t, "db1", coll.DB)
		assert.Equal(t, "coll1", coll.Schema.Name)
		assert.Equal(t, "desc", coll.Schema.Description)
		require.Len(t, coll.Schema.Properties, 1)
		assert.Equal(t, "key", coll.Schema.Properties[0].GetKey())
		assert.Equal(t, "val", coll.Schema.Properties[0].GetValue())
		require.Len(t, coll.Schema.Functions, 1)
		assert.Equal(t, "func", coll.Schema.Functions[0].GetName())
		require.Len(t, coll.Schema.Functions[0].GetInputFieldNames(), 1)
		assert.Equal(t, "hello", coll.Schema.Functions[0].GetInputFieldNames()[0])
		require.Len(t, coll.Schema.Fields, 1)
		assert.Equal(t, "field", coll.Schema.Fields[0].GetName())
		assert.Equal(t, schemapb.DataType_Int64, coll.Schema.Fields[0].GetDataType())
		assert.True(t, coll.Schema.Fields[0].GetIsPrimaryKey())
		assert.True(t, coll.Schema.GetEnableDynamicField())
		assert.Equal(t, commonpb.ConsistencyLevel_Bounded, coll.ConsLevel)
		assert.Equal(t, int32(10), coll.ShardNum)
		assert.Equal(t, 0, coll.PartitionNum)

		require.Len(t, coll.Properties, 2)
		assert.Equal(t, "key", coll.Properties[0].GetKey())
		assert.Equal(t, "val", coll.Properties[0].GetValue())
		assert.Equal(t, common.DisableFuncRuntimeCheck, coll.Properties[1].GetKey())
		assert.Equal(t, "true", coll.Properties[1].GetValue())
	})
	cli.EXPECT().HasFeature(milvus.FuncRuntimeCheck).Return(true).Twice()
	ct.grpcCli = cli

	input, addFields, err := ct.createCollectionInput()
	require.NoError(t, err)
	require.NoError(t, ct.createColl(t.Context(), input, addFields))

	// Collection override replaces the backup's description on the created schema.
	ct.collOverride = CollOverride{Description: "overridden desc"}
	overridden, _, err := ct.createCollectionInput()
	require.NoError(t, err)
	assert.Equal(t, "overridden desc", overridden.Schema.Description)
}

func TestCollDDLTask_checkFieldIDs(t *testing.T) {
	newTask := func() *collDDLTask {
		return &collDDLTask{
			option: &Option{},
			target: collref.New("db", "coll"),
			logger: zap.NewNop(),
			collBackup: &backuppb.CollectionBackupInfo{
				Size: 1,
				Schema: &backuppb.CollectionSchema{
					Fields: []*backuppb.FieldSchema{{FieldID: common.StartOfUserFieldID, Name: "id", DataType: backuppb.DataType_Int64}},
				},
			},
		}
	}

	t.Run("MetaOnlySkips", func(t *testing.T) {
		ddlt := newTask()
		ddlt.option.MetaOnly = true
		assert.NoError(t, ddlt.checkFieldIDs(t.Context()))
	})

	t.Run("EmptyCollectionSkips", func(t *testing.T) {
		ddlt := newTask()
		ddlt.collBackup.Size = 0
		assert.NoError(t, ddlt.checkFieldIDs(t.Context()))
	})

	t.Run("MatchingIDs", func(t *testing.T) {
		ddlt := newTask()
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: common.StartOfUserFieldID, Name: "id"}}},
		}, nil).Once()
		ddlt.grpcCli = cli
		assert.NoError(t, ddlt.checkFieldIDs(t.Context()))
	})

	t.Run("MismatchedIDs", func(t *testing.T) {
		ddlt := newTask()
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: common.StartOfUserFieldID + 1, Name: "id"}}},
		}, nil).Once()
		ddlt.grpcCli = cli
		err := ddlt.checkFieldIDs(t.Context())
		require.Error(t, err)
		assert.ErrorContains(t, err, "verify target field ids")
	})
}

func TestDDLResumeCompletesDoneStep(t *testing.T) {
	ddl, _, tracker := newResumeDDLTask(t, &Option{EnableResume: true}, nil)
	tracker.SetExecuting()
	tracker.SetDDLProgress(int(ddlDone), 123)
	require.NoError(t, ddl.Execute(t.Context()))
	assert.Equal(t, jobstate.RestoreDDLSuccess, tracker.State())
}

func TestDDLResumeAtFailedIndex(t *testing.T) {
	// DropExistCollection is enabled to prove resuming at ddlIndexes neither drops
	// nor recreates the already-created collection.
	ddl, cli, tracker := newResumeDDLTask(t, &Option{
		EnableResume:        true,
		DropExistCollection: true,
		DropExistIndex:      true,
	}, nil)
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(false, nil).Once()
	cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(nil).Once()
	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{CollectionID: 100}, nil).Once()
	cli.EXPECT().ListIndex(mock.Anything, collref.New("db", "coll")).Return([]*milvuspb.IndexDescription{{IndexName: "idx"}}, nil).Once()
	cli.EXPECT().DropIndex(mock.Anything, collref.New("db", "coll"), "idx").Return(assert.AnError).Once()
	require.ErrorIs(t, ddl.Execute(t.Context()), assert.AnError)
	assert.Equal(t, jobstate.RestoreDDLFail, tracker.State())
	step, id := tracker.DDLProgress()
	assert.Equal(t, int(ddlIndexes), step)
	assert.Equal(t, int64(100), id)
	assert.True(t, tracker.CreateTargetPrepared())

	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{CollectionID: 101}, nil).Once()
	require.ErrorContains(t, ddl.Execute(t.Context()), "identity changed")

	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{CollectionID: 100}, nil).Once()
	cli.EXPECT().ListIndex(mock.Anything, collref.New("db", "coll")).Return(nil, nil).Once()
	require.NoError(t, ddl.Execute(t.Context()))
	require.NoError(t, ddl.Execute(t.Context()))
	assert.Equal(t, jobstate.RestoreDDLSuccess, tracker.State())
}

func TestDDLResumeCreateWithoutRecordedID(t *testing.T) {
	for _, tc := range []struct {
		name          string
		createApplied bool
		createAcked   bool
	}{
		{name: "CreateReplyLost", createApplied: true},
		{name: "DescribeFailedAfterCreate", createApplied: true, createAcked: true},
		{name: "CreateDidNotReachMilvus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backup := &backuppb.CollectionBackupInfo{Schema: &backuppb.CollectionSchema{
				EnableDynamicField: true,
				Fields:             []*backuppb.FieldSchema{{Name: "pk", FieldID: 100}, {Name: "extra", FieldID: 102}},
			}}
			ddl, cli, tracker := newResumeDDLTask(t, &Option{EnableResume: true}, backup)
			newDDL := func() *collDDLTask {
				return newCollDDLTask("restore", &Option{EnableResume: true}, CollOverride{}, backup, ddl.target, cli, tracker)
			}
			cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(false, nil).Once()
			if tc.createAcked {
				cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(nil).Once()
				cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(nil, assert.AnError).Once()
			} else {
				cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(assert.AnError).Once()
			}
			require.ErrorIs(t, newDDL().Execute(t.Context()), assert.AnError)
			step, id := tracker.DDLProgress()
			assert.Equal(t, int(ddlSchema), step)
			assert.True(t, tracker.CreateTargetPrepared())
			assert.Zero(t, id)

			cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(tc.createApplied, nil).Once()
			if !tc.createApplied {
				cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(nil).Once()
			}
			info := &milvuspb.DescribeCollectionResponse{CollectionID: 200, Schema: &schemapb.CollectionSchema{}}
			cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(info, nil).Once()
			cli.EXPECT().AddField(mock.Anything, collref.New("db", "coll"), mock.MatchedBy(func(f *schemapb.FieldSchema) bool {
				return f.GetName() == "extra"
			})).Return(nil).Once()
			require.NoError(t, newDDL().Execute(t.Context()))
			step, id = tracker.DDLProgress()
			assert.Equal(t, int(ddlDone), step)
			assert.Equal(t, int64(200), id)
		})
	}
}

func TestDDLResumeRejectsTargetBeforeCreateAttempt(t *testing.T) {
	ddl, cli, tracker := newResumeDDLTask(t, &Option{EnableResume: true}, nil)
	tracker.SetFail(assert.AnError)
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(true, nil).Once()
	assert.ErrorContains(t, ddl.Execute(t.Context()), "collection already exists")
}

func TestDDLResumeDropBeforeCreate(t *testing.T) {
	ddl, cli, tracker := newResumeDDLTask(t, &Option{EnableResume: true, DropExistCollection: true}, nil)
	newDDL := func() *collDDLTask {
		return newCollDDLTask("restore", &Option{EnableResume: true, DropExistCollection: true}, CollOverride{}, ddl.collBackup, ddl.target, cli, tracker)
	}
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(false, assert.AnError).Once()
	require.ErrorIs(t, newDDL().Execute(t.Context()), assert.AnError)
	step, _ := tracker.DDLProgress()
	assert.Equal(t, int(ddlSchema), step)
	assert.False(t, tracker.CreateTargetPrepared())

	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(true, nil).Once()
	cli.EXPECT().DropCollection(mock.Anything, collref.New("db", "coll")).Return(assert.AnError).Once()
	require.ErrorIs(t, newDDL().Execute(t.Context()), assert.AnError)
	assert.False(t, tracker.CreateTargetPrepared())

	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(true, nil).Once()
	cli.EXPECT().DropCollection(mock.Anything, collref.New("db", "coll")).Return(nil).Once()
	cli.EXPECT().CreateCollection(mock.Anything, mock.Anything).Return(assert.AnError).Once().Run(func(mock.Arguments) {
		step, id := tracker.DDLProgress()
		assert.Equal(t, int(ddlSchema), step)
		assert.True(t, tracker.CreateTargetPrepared())
		assert.Zero(t, id)
	})
	require.ErrorIs(t, newDDL().Execute(t.Context()), assert.AnError)

	// A failed existence check or a disappearance before Describe must stop this attempt.
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(false, assert.AnError).Once()
	require.ErrorIs(t, newDDL().Execute(t.Context()), assert.AnError)
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(true, nil).Twice()
	gone := errors.New("collection not found")
	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(nil, gone).Once()
	require.ErrorIs(t, newDDL().Execute(t.Context()), gone)
	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{CollectionID: 200}, nil).Once()
	require.NoError(t, newDDL().Execute(t.Context()))
	step, id := tracker.DDLProgress()
	assert.Equal(t, int(ddlDone), step)
	assert.Equal(t, int64(200), id)
}

func TestDDLResumeDoesNotRecreateBoundCollection(t *testing.T) {
	ddl, cli, tracker := newResumeDDLTask(t, &Option{EnableResume: true, DropExistCollection: true}, nil)
	tracker.SetDDLProgress(int(ddlSchema), 100)
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(false, nil).Once()
	assert.ErrorContains(t, ddl.Execute(t.Context()), "bound collection db.coll (ID 100) no longer exists")
	step, id := tracker.DDLProgress()
	assert.Equal(t, int(ddlSchema), step)
	assert.Equal(t, int64(100), id)
}

func TestResumeAddsOnlyMissingFields(t *testing.T) {
	backup := &backuppb.CollectionBackupInfo{Schema: &backuppb.CollectionSchema{
		EnableDynamicField: true,
		Fields:             []*backuppb.FieldSchema{{Name: "pk", FieldID: 100}, {Name: "a", FieldID: 102}, {Name: "b", FieldID: 103}},
	}}
	ddl, cli, tracker := newResumeDDLTask(t, &Option{EnableResume: true, DropExistCollection: true}, backup)
	tracker.SetDDLProgress(int(ddlSchema), 200)
	tracker.SetFail(assert.AnError)
	info := &milvuspb.DescribeCollectionResponse{CollectionID: 200, Schema: &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{{Name: "a", FieldID: 102}},
	}}
	cli.EXPECT().HasCollection(mock.Anything, collref.New("db", "coll")).Return(true, nil).Twice()
	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(info, nil).Twice()
	cli.EXPECT().AddField(mock.Anything, collref.New("db", "coll"), mock.MatchedBy(func(f *schemapb.FieldSchema) bool {
		return f.GetName() == "b" && f.GetFieldID() == 103
	})).Return(assert.AnError).Once()
	require.ErrorIs(t, ddl.Execute(t.Context()), assert.AnError)
	// The server applied the request before the client saw the error.
	info.Schema.Fields = append(info.Schema.Fields, &schemapb.FieldSchema{Name: "b", FieldID: 103})
	require.NoError(t, ddl.Execute(t.Context()))

	// Older targets may omit optional attributes like TypeParams; identity matches on core fields.
	planned := &schemapb.FieldSchema{
		Name: "arr", FieldID: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
	}
	older := &schemapb.FieldSchema{Name: "arr", FieldID: 104, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64}
	missing, err := missingFields([]*schemapb.FieldSchema{planned}, []*schemapb.FieldSchema{older})
	require.NoError(t, err)
	assert.Empty(t, missing)
}

func TestMissingFieldsRejectsConflicts(t *testing.T) {
	field := &schemapb.FieldSchema{Name: "a", FieldID: 102, DataType: schemapb.DataType_Int64}
	for _, existing := range []*schemapb.FieldSchema{
		{Name: "a", FieldID: 103, DataType: field.DataType},
		{Name: "other", FieldID: 102, DataType: field.DataType},
		{Name: "a", FieldID: 102, DataType: schemapb.DataType_Bool},
		{Name: "a", FieldID: 102, DataType: field.DataType, ElementType: schemapb.DataType_Int64},
	} {
		_, err := missingFields([]*schemapb.FieldSchema{field}, []*schemapb.FieldSchema{existing})
		assert.ErrorContains(t, err, "conflicts")
	}
}

func TestDDLContinuesAfterListIndexError(t *testing.T) {
	ddl, cli, _ := newResumeDDLTask(t, &Option{
		EnableResume:         true,
		SkipCreateCollection: true,
		DropExistIndex:       true,
	}, nil)
	cli.EXPECT().DescribeCollection(mock.Anything, collref.New("db", "coll")).Return(&milvuspb.DescribeCollectionResponse{CollectionID: 100}, nil).Once()
	cli.EXPECT().ListIndex(mock.Anything, collref.New("db", "coll")).Return(nil, assert.AnError).Once()
	assert.NoError(t, ddl.Execute(t.Context()))
}
