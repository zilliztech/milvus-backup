package backup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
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
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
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

func TestCollDMLTask_verifySegmentsData(t *testing.T) {
	const (
		backupDir = "bak"
		collID    = int64(1)
		fieldID   = int64(100)
	)

	newSeg := func(partID, segID, insertLogID, deltaLogID int64) *backuppb.SegmentBackupInfo {
		return &backuppb.SegmentBackupInfo{
			CollectionId: collID,
			PartitionId:  partID,
			SegmentId:    segID,
			GroupId:      segID,
			Binlogs: []*backuppb.FieldBinlog{
				{FieldID: fieldID, Binlogs: []*backuppb.Binlog{
					{LogId: insertLogID, LogSize: 5},
				}},
			},
			Deltalogs: []*backuppb.FieldBinlog{
				{Binlogs: []*backuppb.Binlog{
					{LogId: deltaLogID, LogSize: 7},
				}},
			},
		}
	}
	insertKey := func(seg *backuppb.SegmentBackupInfo, logID int64) string {
		return mpath.Join(
			mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(seg.GetPartitionId()), mpath.SegmentID(seg.GetSegmentId()), mpath.GroupID(seg.GetGroupId())),
			mpath.FieldID(fieldID), mpath.LogID(logID))
	}
	deltaKey := func(seg *backuppb.SegmentBackupInfo, logID int64) string {
		return mpath.Join(
			mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(seg.GetPartitionId()), mpath.SegmentID(seg.GetSegmentId()), mpath.GroupID(seg.GetGroupId())),
			mpath.LogID(logID))
	}
	insertColl := mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID))
	deltaColl := mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID))
	insertPart := func(partID int64) string {
		return mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(partID))
	}
	deltaPart := func(partID int64) string {
		return mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(collID), mpath.PartitionID(partID))
	}

	segA := newSeg(2, 3, 10, 20)
	segB := newSeg(4, 5, 11, 21)
	// bigSegs holds more than _maxVerifyGroupKeys segments across two
	// partitions, so one collection level list cannot cover it and the split
	// must fall through to the partition dirs.
	bigSegs := func() []*backuppb.SegmentBackupInfo {
		segs := make([]*backuppb.SegmentBackupInfo, 0, 2*(_maxVerifyGroupKeys/2+1))
		for i := 0; i <= _maxVerifyGroupKeys/2; i++ {
			segs = append(segs, newSeg(2, int64(1000+i), 10, 20), newSeg(4, int64(2000+i), 11, 21))
		}
		return segs
	}()
	insertObjs := func(partID, baseSegID, logID int64, n int) []storage.ObjectAttr {
		objs := make([]storage.ObjectAttr, 0, n)
		for i := range n {
			key := insertKey(newSeg(partID, baseSegID+int64(i), logID, 20), logID)
			objs = append(objs, storage.ObjectAttr{Key: key, Length: 5})
		}
		return objs
	}
	deltaObjs := func(partID, baseSegID, logID int64, n int) []storage.ObjectAttr {
		objs := make([]storage.ObjectAttr, 0, n)
		for i := range n {
			key := deltaKey(newSeg(partID, baseSegID+int64(i), 11, logID), logID)
			objs = append(objs, storage.ObjectAttr{Key: key, Length: 7})
		}
		return objs
	}

	newTask := func(st storage.Client) *collDMLTask {
		dmlt := newTestCollDMLTask()
		dmlt.backupStorage = st
		dmlt.backupDir = backupDir
		return dmlt
	}

	t.Run("SmallSetListsCollectionDirOnce", func(t *testing.T) {
		st := storagetest.NewMockClient(t)
		st.EXPECT().NewObjectIter(mock.Anything, insertColl, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: insertKey(segA, 10), Length: 5},
				{Key: insertKey(segB, 11), Length: 5},
			})).Once()
		st.EXPECT().NewObjectIter(mock.Anything, deltaColl, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{
				{Key: deltaKey(segA, 20), Length: 7},
				{Key: deltaKey(segB, 21), Length: 7},
			})).Once()

		err := newTask(st).verifySegmentsData(context.Background(), collID, []*backuppb.SegmentBackupInfo{segA, segB})
		assert.NoError(t, err)
	})

	t.Run("LargeSetSplitsByPartition", func(t *testing.T) {
		n := _maxVerifyGroupKeys/2 + 1
		st := storagetest.NewMockClient(t)
		// the collection dir itself must never be listed for a large set
		st.EXPECT().NewObjectIter(mock.Anything, insertPart(2), true).
			Return(storagetest.NewMockObjectIterator(insertObjs(2, 1000, 10, n))).Once()
		st.EXPECT().NewObjectIter(mock.Anything, insertPart(4), true).
			Return(storagetest.NewMockObjectIterator(insertObjs(4, 2000, 11, n))).Once()
		st.EXPECT().NewObjectIter(mock.Anything, deltaPart(2), true).
			Return(storagetest.NewMockObjectIterator(deltaObjs(2, 1000, 20, n))).Once()
		st.EXPECT().NewObjectIter(mock.Anything, deltaPart(4), true).
			Return(storagetest.NewMockObjectIterator(deltaObjs(4, 2000, 21, n))).Once()

		err := newTask(st).verifySegmentsData(context.Background(), collID, bigSegs)
		assert.NoError(t, err)
	})

	t.Run("InsertMissing", func(t *testing.T) {
		st := storagetest.NewMockClient(t)
		st.EXPECT().NewObjectIter(mock.Anything, insertColl, true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()

		err := newTask(st).verifySegmentsData(context.Background(), collID, []*backuppb.SegmentBackupInfo{segA})
		assert.ErrorContains(t, err, "verify insert logs")
	})

	t.Run("MissingInOneSplitGroup", func(t *testing.T) {
		n := _maxVerifyGroupKeys/2 + 1
		st := storagetest.NewMockClient(t)
		st.EXPECT().NewObjectIter(mock.Anything, insertPart(2), true).
			Return(storagetest.NewMockObjectIterator(insertObjs(2, 1000, 10, n))).Maybe()
		st.EXPECT().NewObjectIter(mock.Anything, insertPart(4), true).
			Return(storagetest.NewMockObjectIterator(nil)).Once()

		err := newTask(st).verifySegmentsData(context.Background(), collID, bigSegs)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "verify insert logs")
		assert.Contains(t, err.Error(), insertPart(4)) // the failing split prefix is in the error
	})

	t.Run("DeltaSizeMismatch", func(t *testing.T) {
		st := storagetest.NewMockClient(t)
		st.EXPECT().NewObjectIter(mock.Anything, insertColl, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: insertKey(segA, 10), Length: 5}})).Once()
		st.EXPECT().NewObjectIter(mock.Anything, deltaColl, true).
			Return(storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: deltaKey(segA, 20), Length: 1}})).Once()

		err := newTask(st).verifySegmentsData(context.Background(), collID, []*backuppb.SegmentBackupInfo{segA})
		assert.ErrorContains(t, err, "verify delta logs")
	})

	t.Run("NoSegments", func(t *testing.T) {
		st := storagetest.NewMockClient(t) // no list expected

		err := newTask(st).verifySegmentsData(context.Background(), collID, nil)
		assert.NoError(t, err)
	})
}

func TestSplitByPrefix(t *testing.T) {
	const dir = "bak/binlogs/insert_log/1/"

	// keyed fills expected with n keys file-0 .. file-n-1 under prefix.
	keyed := func(prefix string, n int) map[string]int64 {
		keys := make(map[string]int64, n)
		for i := range n {
			keys[fmt.Sprintf("%sfile-%d", prefix, i)] = int64(i)
		}
		return keys
	}
	merge := func(ms ...map[string]int64) map[string]int64 {
		out := make(map[string]int64)
		for _, m := range ms {
			maps.Copy(out, m)
		}
		return out
	}

	t.Run("GroupWithinBoundStaysWhole", func(t *testing.T) {
		expected := keyed(dir+"p1/s1/", _maxVerifyGroupKeys)
		leaves := splitByPrefix(dir+"p1/", expected)
		assert.Equal(t, map[string]map[string]int64{dir + "p1/": expected}, leaves)
	})

	t.Run("SplitsByNextLevel", func(t *testing.T) {
		s1 := keyed(dir+"p1/s1/", 1100)
		s2 := keyed(dir+"p1/s2/", 1000)
		expected := merge(s1, s2)
		leaves := splitByPrefix(dir+"p1/", expected)
		assert.Equal(t, map[string]map[string]int64{
			dir + "p1/s1/": s1,
			dir + "p1/s2/": s2,
		}, leaves)
	})

	t.Run("SingleChildRecursesToDeeperLevel", func(t *testing.T) {
		// every key shares the same child dir, so one split is no split;
		// the recursion must follow the single child down.
		a := keyed(dir+"p1/s1/a/", 1100)
		b := keyed(dir+"p1/s1/b/", 1100)
		expected := merge(a, b)
		leaves := splitByPrefix(dir+"p1/", expected)
		assert.Equal(t, map[string]map[string]int64{
			dir + "p1/s1/a/": a,
			dir + "p1/s1/b/": b,
		}, leaves)
	})

	t.Run("FlatFilesAboveBoundStayWhole", func(t *testing.T) {
		// no sub dir below the prefix: a flat set of files walks one dir on
		// a hierarchical backend, so it stays one paged list.
		expected := keyed(dir+"p1/s1/", _maxVerifyGroupKeys+100)
		leaves := splitByPrefix(dir+"p1/s1/", expected)
		assert.Equal(t, map[string]map[string]int64{dir + "p1/s1/": expected}, leaves)
	})

	t.Run("KeysOutsideDirStayWhole", func(t *testing.T) {
		expected := merge(
			keyed(dir+"p1/", _maxVerifyGroupKeys+100),
			map[string]int64{"other/insert_log/1/x": 1},
		)
		leaves := splitByPrefix(dir+"p1/", expected)
		assert.Equal(t, map[string]map[string]int64{dir + "p1/": expected}, leaves)
	})
}

func TestCollDMLTask_Execute(t *testing.T) {
	collRef := collref.New("db1", "coll1")

	newArgs := func(t *testing.T, cli milvus.Grpc, backupStorage storage.Client) (collTaskArgs, *jobstate.BackupTracker) {
		mgr := jobstate.NewStore()
		tracker, err := mgr.AddBackupTask("task-1", "mybackup")
		require.NoError(t, err)

		return collTaskArgs{
			TaskID:        "task-1",
			tracker:       tracker,
			MetaBuilder:   newMetaBuilder("task-1", "mybackup"),
			Grpc:          cli,
			BackupStorage: backupStorage,
			BackupDir:     "bak",
			gcCtrl:        &emptyGCCtrl{},
		}, tracker
	}

	t.Run("SettlesSuccess", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").
			Return(&milvuspb.DescribeCollectionResponse{CollectionID: 1}, nil)
		cli.EXPECT().GetPersistentSegmentInfo(mock.Anything, "db1", "coll1").Return(nil, nil)

		// No segments means nothing to copy, and the verify step short-circuits
		// on an empty expectation set without listing.
		args, tracker := newArgs(t, cli, storagetest.NewMockClient(t))
		require.NoError(t, newCollDMLTask(collRef, args).Execute(context.Background()))

		dml := tracker.Snapshot().Colls[collRef].DML
		require.NotNil(t, dml)
		assert.Equal(t, jobstate.BackupCollDMLStateSuccess, dml.State)
		assert.Zero(t, dml.TotalSize)
		assert.False(t, dml.EndTime.IsZero())
	})

	t.Run("SettlesFail", func(t *testing.T) {
		cli := milvus.NewMockGrpc(t)
		cli.EXPECT().DescribeCollection(mock.Anything, "db1", "coll1").Return(nil, errors.New("boom"))

		args, tracker := newArgs(t, cli, storagetest.NewMockClient(t))
		err := newCollDMLTask(collRef, args).Execute(context.Background())
		assert.ErrorContains(t, err, "boom")

		dml := tracker.Snapshot().Colls[collRef].DML
		require.NotNil(t, dml)
		assert.Equal(t, jobstate.BackupCollDMLStateFail, dml.State)
		assert.Contains(t, dml.ErrorMessage, "boom")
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
				require.NotNil(t, co.Copied)

				mu.Lock()
				gotAttrs = append(gotAttrs, attrs...)
				mu.Unlock()

				for _, attr := range attrs {
					co.Copied.Add(attr.Src.Length)
				}
				return nil
			},
		}

		args, tracker := newArgs(t, cli, backupSt)
		args.MilvusStorage = milvusSt
		args.MilvusRootPath = milvusRoot
		args.Copier = cp
		args.Throttling.SegSem = semaphore.NewWeighted(2)

		require.NoError(t, newCollDMLTask(collRef, args).Execute(context.Background()))

		assert.ElementsMatch(t, []storage.CopyAttr{
			{Src: seg1Insert1, DestKey: destInsert1},
			{Src: seg1Insert2, DestKey: destInsert2},
			{Src: seg1Delta, DestKey: destDelta1},
			{Src: seg2Delta, DestKey: destDelta2},
		}, gotAttrs)

		dml := tracker.Snapshot().Colls[collRef].DML
		require.NotNil(t, dml)
		assert.Equal(t, jobstate.BackupCollDMLStateSuccess, dml.State)
		assert.Equal(t, int64(50), dml.TotalSize)
		assert.Equal(t, int64(50), dml.CopiedSize)
	})

	t.Run("CopyFailureSkipsVerifyAndSettlesFail", func(t *testing.T) {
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

		args, tracker := newArgs(t, cli, storagetest.NewMockClient(t))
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

		dml := tracker.Snapshot().Colls[collRef].DML
		require.NotNil(t, dml)
		assert.Equal(t, jobstate.BackupCollDMLStateFail, dml.State)
		assert.Contains(t, dml.ErrorMessage, "copy boom")
	})

	t.Run("NilCopierWithSegmentsFails", func(t *testing.T) {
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

		args, tracker := newArgs(t, cli, storagetest.NewMockClient(t))
		args.MilvusStorage = milvusSt
		args.MilvusRootPath = milvusRoot
		args.Throttling.SegSem = semaphore.NewWeighted(1)

		err := newCollDMLTask(collRef, args).Execute(context.Background())
		assert.ErrorContains(t, err, "storage copier is nil")

		dml := tracker.Snapshot().Colls[collRef].DML
		require.NotNil(t, dml)
		assert.Equal(t, jobstate.BackupCollDMLStateFail, dml.State)
	})
}
