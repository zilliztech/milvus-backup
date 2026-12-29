package apiv1

import (
	"time"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// The renderers turn the transport-neutral reads — the artifact meta and the
// jobstate views — into the v1 wire shapes. They used to live next to the pb
// conversions in internal/pbconv and moved with the wire types: the mapping
// they encode (the state codes, the progress percent) is the v1 contract.
// The CLI's get command renders the same brief, which is why these are
// exported.

func NewRestoreCollTaskResp(collRef collref.Name, coll jobstate.RestoreCollStatus) *RestoreCollectionTaskResponse {
	state, errMessage, endTime := restoreCollState(coll)

	return &RestoreCollectionTaskResponse{
		StateCode:            restoreStateToPB(state),
		ErrorMessage:         errMessage,
		StartTime:            coll.StartTime.Unix(),
		EndTime:              endTime.Unix(),
		Progress:             restoreCollProgress(coll),
		TargetDbName:         collRef.DBName(),
		TargetCollectionName: collRef.CollName(),
	}
}

func NewRestoreTaskResp(status jobstate.RestoreStatus) *RestoreBackupTaskResponse {
	collTaskResps := make([]*RestoreCollectionTaskResponse, 0, len(status.Colls))
	for collRef, coll := range status.Colls {
		collTaskResps = append(collTaskResps, NewRestoreCollTaskResp(collRef, coll))
	}

	return &RestoreBackupTaskResponse{
		EnableResume:           status.EnableResume,
		Id:                     status.ID,
		StateCode:              restoreStateToPB(status.State),
		ErrorMessage:           status.ErrorMessage,
		StartTime:              status.StartTime.Unix(),
		EndTime:                status.EndTime.Unix(),
		Progress:               restoreProgress(status),
		CollectionRestoreTasks: collTaskResps,
	}
}

// restoreCollState renders one collection's aggregate state from its halves:
// a failed half fails the collection — the schema half's error wins over a
// job's because it failed earlier in the flow — every present half settling
// succeeds it, a collection nothing has started for is initial, and anything
// else is in flight. The aggregate is a rendering, not a stored state: the
// store keeps the halves, and nobody owns the collection as a whole.
func restoreCollState(coll jobstate.RestoreCollStatus) (jobstate.RestoreState, string, time.Time) {
	if coll.DDL != nil && coll.DDL.State == jobstate.RestoreDDLFail {
		return jobstate.RestoreStateFail, coll.DDL.ErrorMessage, coll.DDL.EndTime
	}
	for _, job := range coll.Jobs {
		if job.State == jobstate.RestoreJobFailed {
			return jobstate.RestoreStateFail, job.ErrorMessage, job.EndTime
		}
	}

	allSettled := coll.DDL == nil || coll.DDL.State == jobstate.RestoreDDLSuccess
	anyStarted := coll.DDL != nil && coll.DDL.State != jobstate.RestoreDDLPending
	var endTime time.Time
	if coll.DDL != nil {
		endTime = coll.DDL.EndTime
	}
	for _, job := range coll.Jobs {
		allSettled = allSettled && job.State == jobstate.RestoreJobCompleted
		anyStarted = anyStarted || job.State != jobstate.RestoreJobPending
		if job.EndTime.After(endTime) {
			endTime = job.EndTime
		}
	}

	switch {
	case allSettled && (coll.DDL != nil || len(coll.Jobs) != 0):
		return jobstate.RestoreStateSuccess, "", endTime
	case anyStarted:
		return jobstate.RestoreStateExecuting, "", time.Time{}
	default:
		return jobstate.RestoreStateInitial, "", time.Time{}
	}
}

// restoreCollProgress renders one collection's percent from its jobs: a
// completed job counts fully, a running one by its reported ratio. The schema
// half is a handful of RPCs with no meaningful size, so it never weighs in.
func restoreCollProgress(coll jobstate.RestoreCollStatus) int32 {
	state, _, _ := restoreCollState(coll)
	if state == jobstate.RestoreStateSuccess {
		return 100
	}
	if coll.TotalSize == 0 {
		return 1
	}

	var restoredSize int64
	for _, job := range coll.Jobs {
		progress := job.Progress
		if job.State == jobstate.RestoreJobCompleted {
			progress = 100
		}
		restoredSize += job.Size * int64(progress) / 100
	}

	progress := int32(float64(restoredSize) / float64(coll.TotalSize) * 100)
	// don't report zero once the collection is underway
	if progress == 0 {
		return 1
	}

	return progress
}

// restoreProgress renders the job's percent: success is full, otherwise the
// size-weighted mean of the collections' percents.
func restoreProgress(status jobstate.RestoreStatus) int32 {
	if status.State == jobstate.RestoreStateSuccess {
		return 100
	}

	var restoredSize, totalSize int64
	for _, coll := range status.Colls {
		restoredSize += coll.TotalSize * int64(restoreCollProgress(coll)) / 100
		totalSize += coll.TotalSize
	}
	if totalSize == 0 {
		// don't report zero once the job is underway
		return 1
	}

	progress := int32(float64(restoredSize) / float64(totalSize) * 100)
	if progress == 0 {
		return 1
	}

	return progress
}

// restoreStateToPB renders a restore state as the v1 wire code.
func restoreStateToPB(state jobstate.RestoreState) backuppb.RestoreTaskStateCode {
	switch state {
	case jobstate.RestoreStateExecuting:
		return backuppb.RestoreTaskStateCode_EXECUTING
	case jobstate.RestoreStateSuccess:
		return backuppb.RestoreTaskStateCode_SUCCESS
	case jobstate.RestoreStateFail:
		return backuppb.RestoreTaskStateCode_FAIL
	case jobstate.RestoreStateFailedCleanupPending:
		return backuppb.RestoreTaskStateCode_FAILED_CLEANUP_PENDING
	case jobstate.RestoreStateFailedCleaned:
		return backuppb.RestoreTaskStateCode_FAILED_CLEANED
	default:
		return backuppb.RestoreTaskStateCode_INITIAL
	}
}

// BackupTaskSnapshot pairs a task manager ID with its point-in-time task tree
// snapshot for v1 backup status projection.
type BackupTaskSnapshot struct {
	ID       string
	Snapshot task.NodeSnapshot
}

// NewBackupInfoBrief merges the two halves of the v1 get_backup answer: the
// task tree snapshot overlays progress and live status, while the persisted
// artifact carries everything else.
func NewBackupInfoBrief(taskSnap *BackupTaskSnapshot, info *backuppb.BackupInfo, metaSize int64) *BackupInfoBrief {
	brief := &BackupInfoBrief{MetaSize: metaSize}

	if taskSnap != nil {
		snap := taskSnap.Snapshot
		brief.Name = snap.Labels[backup.LabelBackupName]
		brief.Id = taskSnap.ID
		brief.StateCode = backupStateToPB(snap.State)
		if (snap.State == task.StateFailed || snap.State == task.StateCanceled) && snap.Error != nil {
			brief.ErrorMessage = snap.Error.Error()
		}
		brief.StartTime = unixOrZero(snap.StartTime)
		brief.EndTime = unixOrZero(snap.EndTime)
		brief.Progress = backupProgress(snap)
	}

	if info != nil {
		brief.Name = info.GetName()
		brief.BackupTimestamp = info.GetBackupTimestamp()
		brief.CollectionBackups = newCollBackupBrief(info.GetCollectionBackups())
		brief.Size = info.GetSize()
		brief.MilvusVersion = info.GetMilvusVersion()
		brief.RpcChannelInfo = info.GetRpcChannelInfo()
		brief.DatabaseBackups = info.GetDatabaseBackups()
		brief.Format = info.GetFormat()
	}

	return brief
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}

// backupStateToPB renders a task tree state as the v1 backup wire code.
func backupStateToPB(state task.State) backuppb.BackupTaskStateCode {
	switch state {
	case task.StatePending:
		return backuppb.BackupTaskStateCode_BACKUP_INITIAL
	case task.StateRunning:
		return backuppb.BackupTaskStateCode_BACKUP_EXECUTING
	case task.StateSucceeded:
		return backuppb.BackupTaskStateCode_BACKUP_SUCCESS
	case task.StateFailed, task.StateCanceled:
		return backuppb.BackupTaskStateCode_BACKUP_FAIL
	default:
		return backuppb.BackupTaskStateCode_BACKUP_INITIAL
	}
}

type backupCollSnapshot struct {
	ddl   *task.NodeSnapshot
	flush *task.NodeSnapshot
	dml   *task.NodeSnapshot
}

// backupProgress projects the task tree snapshot onto the v1 percent contract:
// pending reports 1, database/setup phase 5, collection phase averages its
// collections mapped onto [5, 100], success 100, and failure 0.
func backupProgress(root task.NodeSnapshot) int32 {
	switch root.State {
	case task.StatePending:
		return 1
	case task.StateSucceeded:
		return 100
	case task.StateFailed, task.StateCanceled:
		return 0
	case task.StateRunning:
	default:
		return 0
	}

	var (
		hasDBPhase, hasCollPhase        bool
		dbState, collState              task.State
		flushAllRunning, flushAllFailed bool
	)
	colls := make(map[string]*backupCollSnapshot)
	collEntry := func(name string) *backupCollSnapshot {
		entry := colls[name]
		if entry == nil {
			entry = &backupCollSnapshot{}
			colls[name] = entry
		}
		return entry
	}

	var walk func(n task.NodeSnapshot)
	walk = func(n task.NodeSnapshot) {
		switch n.Labels[backup.LabelPhase] {
		case backup.PhaseDatabase:
			hasDBPhase = true
			dbState = n.State
		case backup.PhaseCollection:
			hasCollPhase = true
			collState = n.State
		case backup.PhaseFlush:
			if coll := n.Labels[backup.LabelColl]; coll != "" {
				cp := n
				collEntry(coll).flush = &cp
			} else {
				flushAllRunning = n.State == task.StateRunning
				flushAllFailed = n.State == task.StateFailed || n.State == task.StateCanceled
			}
		case backup.PhaseDDL:
			if coll := n.Labels[backup.LabelColl]; coll != "" {
				cp := n
				collEntry(coll).ddl = &cp
			}
		case backup.PhaseDML:
			if coll := n.Labels[backup.LabelColl]; coll != "" {
				cp := n
				collEntry(coll).dml = &cp
			}
		}
		for _, child := range n.Children {
			walk(child)
		}
	}
	walk(root)

	if hasDBPhase && dbState == task.StatePending && (!hasCollPhase || collState == task.StatePending) {
		return 1
	}
	if !hasCollPhase || collState == task.StatePending || len(colls) == 0 {
		return 5
	}

	var totalProgress int32
	for _, coll := range colls {
		totalProgress += backupCollProgress(coll, flushAllRunning, flushAllFailed)
	}
	return int32(float64(totalProgress)/float64(len(colls))*0.95) + 5
}

// backupCollProgress renders one collection's percent from its labeled leaves.
// A failure on any leaf zeroes it. When a DML leaf exists it drives the percent:
// pending is 10, flushing 12, listing/preparing 15, copying maps onto [15, 100],
// and success 100. Meta-only collections (DDL only) read from the DDL leaf.
func backupCollProgress(coll *backupCollSnapshot, flushAllRunning, flushAllFailed bool) int32 {
	failed := func(n *task.NodeSnapshot) bool {
		return n != nil && (n.State == task.StateFailed || n.State == task.StateCanceled)
	}
	if failed(coll.ddl) || failed(coll.flush) || failed(coll.dml) {
		return 0
	}

	if coll.dml != nil {
		switch coll.dml.State {
		case task.StatePending:
			if flushAllFailed {
				return 0
			}
			if flushAllRunning || (coll.flush != nil && coll.flush.State == task.StateRunning) {
				return 12
			}
			return 10
		case task.StateRunning:
			if coll.dml.Meter != nil && coll.dml.Meter.TotalExact && coll.dml.Meter.Total > 0 {
				done := min(coll.dml.Meter.Done, coll.dml.Meter.Total)
				progress := float64(done) / float64(coll.dml.Meter.Total) * 100
				return int32(progress*0.85) + 15
			}
			return 15
		case task.StateSucceeded:
			return 100
		}
	}

	if coll.ddl != nil {
		switch coll.ddl.State {
		case task.StatePending:
			return 1
		case task.StateRunning:
			return 5
		case task.StateSucceeded:
			return 100
		}
	}

	return 1
}

func newCollBackupBrief(colls []*backuppb.CollectionBackupInfo) []*CollectionBackupInfoBrief {
	briefs := make([]*CollectionBackupInfoBrief, 0, len(colls))
	for _, coll := range colls {
		brief := &CollectionBackupInfoBrief{
			Id:                      coll.GetId(),
			CollectionId:            coll.GetCollectionId(),
			DbName:                  coll.GetDbName(),
			CollectionName:          coll.GetCollectionName(),
			Schema:                  coll.GetSchema(),
			ShardsNum:               coll.GetShardsNum(),
			BackupTimestamp:         coll.GetBackupTimestamp(),
			Size:                    coll.GetSize(),
			HasIndex:                coll.GetHasIndex(),
			IndexInfos:              coll.GetIndexInfos(),
			LoadState:               coll.GetLoadState(),
			BackupPhysicalTimestamp: coll.GetBackupPhysicalTimestamp(),
			ChannelCheckpoints:      coll.GetChannelCheckpoints(),
			Properties:              coll.GetProperties(),
		}
		briefs = append(briefs, brief)
	}

	return briefs
}
