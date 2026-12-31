package backup

import (
	"context"
	"fmt"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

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
