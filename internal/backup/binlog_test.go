package backup

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

type fakeCopier struct {
	copyObjectsFn func(ctx context.Context, attrs []storage.CopyAttr, opts ...storage.CopyOpt) error
}

func (f *fakeCopier) CopyObjects(ctx context.Context, attrs []storage.CopyAttr, opts ...storage.CopyOpt) error {
	return f.copyObjectsFn(ctx, attrs, opts...)
}

func (f *fakeCopier) CopyPrefix(context.Context, string, string, ...storage.CopyOpt) error {
	return errors.New("unexpected CopyPrefix call")
}

func newTestCollDMLTask() *collDMLTask { return &collDMLTask{logger: zap.NewNop()} }

func TestCollDMLTask_groupID(t *testing.T) {
	t.Run("NormalSegment", func(t *testing.T) {
		task := newTestCollDMLTask()
		groupID := task.groupID(&milvuspb.PersistentSegmentInfo{SegmentID: 100, PartitionID: 200})
		assert.Equal(t, int64(100), groupID)
	})

	t.Run("AllPartitionSegment", func(t *testing.T) {
		task := newTestCollDMLTask()
		groupID := task.groupID(&milvuspb.PersistentSegmentInfo{SegmentID: 100, PartitionID: -1})
		assert.Equal(t, int64(0), groupID)
	})
}

func newMockStorage(t *testing.T, prefix string, objs []storage.ObjectAttr) storage.Client {
	iter := storagetest.NewMockObjectIterator(objs)

	st := storagetest.NewMockClient(t)
	st.EXPECT().
		NewObjectIter(mock.Anything, prefix, true).
		Return(iter)
	return st
}

func TestCollDMLTask_listInsertLogByListFile(t *testing.T) {
	t.Run("Normal", func(t *testing.T) {
		dir := mpath.MilvusInsertLogDir("base", mpath.CollectionID(1), mpath.PartitionID(2), mpath.SegmentID(3))
		objs := []storage.ObjectAttr{
			{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(1)), Length: 1},
			{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(2)), Length: 2},
			{Key: mpath.Join(dir, mpath.FieldID(2), mpath.LogID(1)), Length: 3},
			{Key: mpath.Join(dir, mpath.FieldID(2), mpath.LogID(2)), Length: 4},
		}

		st := newMockStorage(t, dir, objs)
		dmlt := newTestCollDMLTask()
		dmlt.milvusStorage = st
		dmlt.milvusRootPath = "base"

		fields, size, err := dmlt.listInsertLogByListFile(context.Background(), dir)
		require.NoError(t, err)
		assert.Equal(t, int64(10), size)
		require.Len(t, fields, 2)
		slices.SortFunc(fields, func(a, b *backuppb.FieldBinlog) int { return cmp.Compare(a.GetFieldID(), b.GetFieldID()) })
		assert.ElementsMatch(t, []*backuppb.Binlog{
			{LogId: 1, LogPath: objs[0].Key, LogSize: 1},
			{LogId: 2, LogPath: objs[1].Key, LogSize: 2},
		}, fields[0].GetBinlogs())

		assert.ElementsMatch(t, []*backuppb.Binlog{
			{LogId: 1, LogPath: objs[2].Key, LogSize: 3},
			{LogId: 2, LogPath: objs[3].Key, LogSize: 4},
		}, fields[1].GetBinlogs())
	})

	t.Run("FileNumNotEqual", func(t *testing.T) {
		dir := mpath.MilvusInsertLogDir("base", mpath.CollectionID(1), mpath.PartitionID(2), mpath.SegmentID(3))
		objs := []storage.ObjectAttr{
			{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(1)), Length: 1},
			{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(2)), Length: 2},
			{Key: mpath.Join(dir, mpath.FieldID(2), mpath.LogID(1)), Length: 3},
		}
		st := newMockStorage(t, dir, objs)

		dmlt := newTestCollDMLTask()
		dmlt.milvusStorage = st
		dmlt.milvusRootPath = "base"

		_, _, err := dmlt.listInsertLogByListFile(context.Background(), dir)
		assert.Error(t, err)
	})
}

func TestCollDMLTask_listDeltaLogByListFile(t *testing.T) {
	dir := mpath.MilvusDeltaLogDir("base", mpath.CollectionID(1), mpath.PartitionID(2), mpath.SegmentID(3))
	objs := []storage.ObjectAttr{
		{Key: mpath.Join(dir, mpath.LogID(1)), Length: 1},
		{Key: mpath.Join(dir, mpath.LogID(2)), Length: 2},
		{Key: mpath.Join(dir, mpath.LogID(3)), Length: 3},
		{Key: mpath.Join(dir, mpath.LogID(4)), Length: 4},
	}
	st := newMockStorage(t, dir, objs)

	dmlt := newTestCollDMLTask()
	dmlt.milvusStorage = st
	dmlt.milvusRootPath = "base"

	fields, size, err := dmlt.listDeltaLogByListFile(context.Background(), dir)
	require.NoError(t, err)
	assert.Equal(t, int64(10), size)
	require.Len(t, fields, 1)

	assert.Equal(t, []*backuppb.Binlog{
		{LogId: 1, LogPath: objs[0].Key, LogSize: 1},
		{LogId: 2, LogPath: objs[1].Key, LogSize: 2},
		{LogId: 3, LogPath: objs[2].Key, LogSize: 3},
		{LogId: 4, LogPath: objs[3].Key, LogSize: 4},
	}, fields[0].GetBinlogs())
}

func TestCollDMLTask_listInsertLogByAPI(t *testing.T) {
	dir := mpath.MilvusInsertLogDir("base", mpath.CollectionID(1), mpath.PartitionID(2), mpath.SegmentID(3))
	objs := []storage.ObjectAttr{
		{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(1)), Length: 1},
		{Key: mpath.Join(dir, mpath.FieldID(1), mpath.LogID(2)), Length: 2},
		{Key: mpath.Join(dir, mpath.FieldID(2), mpath.LogID(1)), Length: 3},
		{Key: mpath.Join(dir, mpath.FieldID(2), mpath.LogID(2)), Length: 4},
	}

	dmlt := newTestCollDMLTask()
	dmlt.milvusStorage = newMockStorage(t, dir, objs)
	dmlt.milvusRootPath = "base"

	binlogs := []milvus.BinlogInfo{{FieldID: 1, LogIDs: []int64{1, 2}}, {FieldID: 2, LogIDs: []int64{1, 2}}}
	fields, size, err := dmlt.listInsertLogByAPI(context.Background(), dir, binlogs)
	require.NoError(t, err)
	assert.Equal(t, int64(10), size)
	require.Len(t, fields, 2)

	assert.Equal(t, []*backuppb.Binlog{
		{LogId: 1, LogPath: objs[0].Key, LogSize: 1},
		{LogId: 2, LogPath: objs[1].Key, LogSize: 2},
	}, fields[0].GetBinlogs())

	assert.Equal(t, []*backuppb.Binlog{
		{LogId: 1, LogPath: objs[2].Key, LogSize: 3},
		{LogId: 2, LogPath: objs[3].Key, LogSize: 4},
	}, fields[1].GetBinlogs())
}

func TestCollDMLTask_listDeltaLogByAPI(t *testing.T) {
	dir := mpath.MilvusDeltaLogDir("base", mpath.CollectionID(1), mpath.PartitionID(2), mpath.SegmentID(3))
	objs := []storage.ObjectAttr{
		{Key: mpath.Join(dir, mpath.LogID(1)), Length: 1},
		{Key: mpath.Join(dir, mpath.LogID(2)), Length: 2},
	}

	dmlt := newTestCollDMLTask()
	dmlt.milvusStorage = newMockStorage(t, dir, objs)
	dmlt.milvusRootPath = "base"

	binlogs := []milvus.BinlogInfo{{FieldID: 1, LogIDs: []int64{1, 2}}}
	fields, size, err := dmlt.listDeltaLogByAPI(context.Background(), dir, binlogs)
	require.NoError(t, err)
	assert.Equal(t, int64(3), size)
	require.Len(t, fields, 1)

	assert.Equal(t, []*backuppb.Binlog{
		{LogId: 1, LogPath: objs[0].Key, LogSize: 1},
		{LogId: 2, LogPath: objs[1].Key, LogSize: 2},
	}, fields[0].GetBinlogs())
}

func TestCollDMLTask_Execute(t *testing.T) {
	collRef := collref.New("db1", "coll1")

	newArgs := func(cli milvus.Grpc, backupStorage storage.Client) collTaskArgs {
		return collTaskArgs{
			TaskID:        "task-1",
			Clients:       testClientsSlot(&runtimeClients{grpc: cli, gcCtrl: &emptyGCCtrl{}}),
			MetaBuilder:   newMetaBuilder("task-1", "mybackup"),
			BackupStorage: backupStorage,
			BackupDir:     "bak",
		}
	}

	t.Run("EmptyCollectionCompletesWithZeroBytes", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").
			Return(&milvuspb.DescribeCollectionResponse{CollectionID: 1}, nil)
		cli.EXPECT().GetPersistentSegmentInfo(mock.Anything, "db1", "coll1").Return(nil, nil)

		// No segments means nothing to copy, and the verify step short-circuits
		// on an empty expectation set without listing.
		dmlt := newCollDMLTask(collRef, newArgs(cli, storagetest.NewMockClient(t)))
		require.NoError(t, dmlt.Execute(context.Background()))

		m := dmlt.Meter()
		assert.Equal(t, task.UnitBytes, m.Unit)
		assert.True(t, m.TotalExact)
		assert.Zero(t, m.Total)
		assert.Zero(t, m.Done)
	})

	t.Run("PropagatesDescribeFailure", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").Return(nil, errors.New("boom"))

		err := newCollDMLTask(collRef, newArgs(cli, storagetest.NewMockClient(t))).Execute(context.Background())
		assert.ErrorContains(t, err, "boom")
	})

	t.Run("CopiesSegmentsViaCopierAndTracksBytes", func(t *testing.T) {
		const (
			milvusRoot = "milvus"
			backupDir  = "bak"
			collID     = int64(1)
			partID     = int64(2)
			seg1ID     = int64(10)
			seg2ID     = int64(20)
		)

		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").
			Return(&milvuspb.DescribeCollectionResponse{CollectionID: collID}, nil)
		cli.EXPECT().GetPersistentSegmentInfo(mock.Anything, "db1", "coll1").
			Return([]*milvuspb.PersistentSegmentInfo{
				{CollectionID: collID, PartitionID: partID, SegmentID: seg1ID, NumRows: 100, Level: commonpb.SegmentLevel_L1},
				{CollectionID: collID, PartitionID: _allPartitionID, SegmentID: seg2ID, NumRows: 10, Level: commonpb.SegmentLevel_L0},
			}, nil)
		cli.EXPECT().HasFeature(milvus.GetSegmentInfo).Return(false)

		seg1InsertDir := mpath.MilvusInsertLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(seg1ID))
		seg1DeltaDir := mpath.MilvusDeltaLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(seg1ID))
		seg2InsertDir := mpath.MilvusInsertLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(_allPartitionID), mpath.SegmentID(seg2ID))
		seg2DeltaDir := mpath.MilvusDeltaLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(_allPartitionID), mpath.SegmentID(seg2ID))

		seg1Insert1 := storage.ObjectAttr{Key: mpath.Join(seg1InsertDir, mpath.FieldID(100), mpath.LogID(1)), Length: 11}
		seg1Insert2 := storage.ObjectAttr{Key: mpath.Join(seg1InsertDir, mpath.FieldID(101), mpath.LogID(2)), Length: 19}
		seg1Delta := storage.ObjectAttr{Key: mpath.Join(seg1DeltaDir, mpath.LogID(3)), Length: 7}
		seg2Delta := storage.ObjectAttr{Key: mpath.Join(seg2DeltaDir, mpath.LogID(4)), Length: 13}

		milvusSt := storagetest.NewMockClient(t)
		milvusSt.EXPECT().NewObjectIter(mock.Anything, seg1InsertDir, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{seg1Insert1, seg1Insert2})).Once()
		milvusSt.EXPECT().NewObjectIter(mock.Anything, seg1DeltaDir, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{seg1Delta})).Once()
		milvusSt.EXPECT().NewObjectIter(mock.Anything, seg2InsertDir, true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()
		milvusSt.EXPECT().NewObjectIter(mock.Anything, seg2DeltaDir, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{seg2Delta})).Once()

		destInsert1 := mpath.Join(
			mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(seg1ID), mpath.GroupID(seg1ID)),
			mpath.FieldID(100), mpath.LogID(1))
		destInsert2 := mpath.Join(
			mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(seg1ID), mpath.GroupID(seg1ID)),
			mpath.FieldID(101), mpath.LogID(2))
		destDelta1 := mpath.Join(
			mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(seg1ID), mpath.GroupID(seg1ID)),
			mpath.LogID(3))
		destDelta2 := mpath.Join(
			mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(_allPartitionID), mpath.SegmentID(seg2ID)),
			mpath.LogID(4))

		backupSt := storagetest.NewMockClient(t)
		backupSt.EXPECT().NewObjectIter(mock.Anything, mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID)), true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: destInsert1, Length: 11},
				{Key: destInsert2, Length: 19},
			})).Once()
		backupSt.EXPECT().NewObjectIter(mock.Anything, mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID)), true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: destDelta1, Length: 7},
				{Key: destDelta2, Length: 13},
			})).Once()

		var mu sync.Mutex
		var gotAttrs []storage.CopyAttr
		cp := &fakeCopier{
			copyObjectsFn: func(_ context.Context, attrs []storage.CopyAttr, opts ...storage.CopyOpt) error {
				var co storage.CopyOptions
				for _, fn := range opts {
					if fn != nil {
						fn(&co)
					}
				}
				if co.Copied == nil {
					return errors.New("expected non-nil Copied counter")
				}

				mu.Lock()
				gotAttrs = append(gotAttrs, attrs...)
				mu.Unlock()

				for _, attr := range attrs {
					co.Copied.Add(attr.Src.Length)
				}
				return nil
			},
		}

		args := newArgs(cli, backupSt)
		args.MilvusStorage = milvusSt
		args.MilvusRootPath = milvusRoot
		args.Copier = cp
		args.Throttling.SegSem = semaphore.NewWeighted(2)

		dmlt := newCollDMLTask(collRef, args)
		require.NoError(t, dmlt.Execute(context.Background()))

		assert.ElementsMatch(t, []storage.CopyAttr{
			{Src: seg1Insert1, DestKey: destInsert1},
			{Src: seg1Insert2, DestKey: destInsert2},
			{Src: seg1Delta, DestKey: destDelta1},
			{Src: seg2Delta, DestKey: destDelta2},
		}, gotAttrs)

		m := dmlt.Meter()
		assert.Equal(t, task.UnitBytes, m.Unit)
		assert.True(t, m.TotalExact)
		assert.Equal(t, int64(50), m.Total)
		assert.Equal(t, int64(50), m.Done)
	})

	t.Run("CopyFailureSkipsVerify", func(t *testing.T) {
		const (
			milvusRoot = "milvus"
			collID     = int64(1)
			partID     = int64(2)
			segID      = int64(10)
		)

		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").
			Return(&milvuspb.DescribeCollectionResponse{CollectionID: collID}, nil)
		cli.EXPECT().GetPersistentSegmentInfo(mock.Anything, "db1", "coll1").
			Return([]*milvuspb.PersistentSegmentInfo{
				{CollectionID: collID, PartitionID: partID, SegmentID: segID, NumRows: 100, Level: commonpb.SegmentLevel_L1},
			}, nil)
		cli.EXPECT().HasFeature(milvus.GetSegmentInfo).Return(false)

		insertDir := mpath.MilvusInsertLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(segID))
		deltaDir := mpath.MilvusDeltaLogDir(milvusRoot, mpath.CollectionID(collID), mpath.PartitionID(partID), mpath.SegmentID(segID))
		milvusSt := storagetest.NewMockClient(t)
		milvusSt.EXPECT().NewObjectIter(mock.Anything, insertDir, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: mpath.Join(insertDir, mpath.FieldID(100), mpath.LogID(1)), Length: 11},
			})).Once()
		milvusSt.EXPECT().NewObjectIter(mock.Anything, deltaDir, true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()

		args := newArgs(cli, storagetest.NewMockClient(t))
		args.MilvusStorage = milvusSt
		args.MilvusRootPath = milvusRoot
		args.Throttling.SegSem = semaphore.NewWeighted(1)
		args.Copier = &fakeCopier{
			copyObjectsFn: func(context.Context, []storage.CopyAttr, ...storage.CopyOpt) error {
				return errors.New("copy boom")
			},
		}

		err := newCollDMLTask(collRef, args).Execute(context.Background())
		assert.ErrorContains(t, err, "copy boom")
	})
}
