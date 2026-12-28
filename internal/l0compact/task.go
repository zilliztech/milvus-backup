package l0compact

import (
	"context"
	"fmt"
	"path"
	"sync/atomic"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

// _copyConcurrency bounds the parallelism when copying the source backup's
// binlog objects into the washed backup.
const _copyConcurrency = 10

// LabelSource is the root node label recording the source backup name.
const LabelSource = "source"

var (
	_ task.Executor  = (*copyBinlogsTask)(nil)
	_ task.Metered   = (*copyBinlogsTask)(nil)
	_ task.Describer = (*copyBinlogsTask)(nil)
	_ task.Executor  = (*foldL0Task)(nil)
	_ task.Metered   = (*foldL0Task)(nil)
	_ task.Describer = (*foldL0Task)(nil)
	_ task.Executor  = (*cleanupL0OrphansTask)(nil)
	_ task.Describer = (*cleanupL0OrphansTask)(nil)
	_ task.Executor  = (*writeMetaTask)(nil)
	_ task.Describer = (*writeMetaTask)(nil)
)

// PlanArgs carries the dependencies needed to build an l0compact task tree.
// Info is treated as read-only; fold-l0 clones it before writing the compacted
// metadata for write-meta via a typed task.Slot.
type PlanArgs struct {
	BackupName string
	OutputName string
	Cli        storage.Client
	SrcDir     string
	DstDir     string
	Info       *backuppb.BackupInfo
	ClearDst   bool
}

// Plan builds the static serial task tree rooted at "l0-compact" that copies
// binlogs, folds L0 segments into per-segment deltalogs, cleans orphaned L0
// delta objects, and writes the washed backup metadata without performing
// remote side effects.
func Plan(args PlanArgs) task.Node {
	foldedMeta := task.NewSlot[*backuppb.BackupInfo]("folded-meta")
	l0segs := allL0Segments(args.Info)

	children := make([]task.Node, 0, 5)
	if args.ClearDst {
		children = append(children, storage.DeletePrefixPlan("clear-dst", storage.DeletePrefixOpt{
			Cli:    args.Cli,
			Prefix: args.DstDir,
		}))
	}

	children = append(children,
		task.Leaf("copy-binlogs", &copyBinlogsTask{
			cli:       args.Cli,
			srcPrefix: mpath.BackupBinlogDir(args.SrcDir),
			dstPrefix: mpath.BackupBinlogDir(args.DstDir),
		}),
		task.Leaf("fold-l0", &foldL0Task{
			cli:     args.Cli,
			srcDir:  args.SrcDir,
			dstDir:  args.DstDir,
			srcInfo: args.Info,
			l0Count: len(l0segs),
			total:   countFoldSegments(args.Info),
			out:     foldedMeta.Writer(),
		}),
		task.Leaf("cleanup-l0-orphans", &cleanupL0OrphansTask{
			cli:    args.Cli,
			dstDir: args.DstDir,
			l0segs: l0segs,
		}),
		task.Leaf("write-meta", &writeMetaTask{
			cli:    args.Cli,
			dstDir: args.DstDir,
			meta:   foldedMeta.Reader(),
		}),
	)

	root := task.Serial("l0-compact", children...).WithDesc(planDesc(args.BackupName, args.OutputName))
	if args.BackupName != "" {
		root.WithLabels(task.Labels{LabelSource: args.BackupName})
	}
	return root
}

func planDesc(backupName, outputName string) string {
	switch {
	case backupName != "" && outputName != "":
		return fmt.Sprintf("backup=%s, output=%s", backupName, outputName)
	case backupName != "":
		return fmt.Sprintf("backup=%s", backupName)
	case outputName != "":
		return fmt.Sprintf("output=%s", outputName)
	default:
		return ""
	}
}

// copyBinlogsTask copies every object under the source backup's binlogs/
// subtree to the same relative path under dstDir while reporting byte progress.
type copyBinlogsTask struct {
	cli       storage.Client
	srcPrefix string
	dstPrefix string

	copied      atomic.Int64
	discovered  atomic.Int64
	listingDone atomic.Bool
}

func (t *copyBinlogsTask) Describe() string {
	return fmt.Sprintf("src=%s, dst=%s, concurrency=%d",
		storage.Location(t.cli, t.srcPrefix),
		storage.Location(t.cli, t.dstPrefix),
		_copyConcurrency)
}

func (t *copyBinlogsTask) Meter() task.Meter {
	done := t.copied.Load()
	exact := t.listingDone.Load()
	total := max(t.discovered.Load(), done)
	phase := "listing binlogs"
	if exact {
		phase = "copying binlogs"
	}
	return task.Meter{
		Unit:       task.UnitBytes,
		Done:       done,
		Total:      total,
		TotalExact: exact,
		Phase:      phase,
	}
}

func (t *copyBinlogsTask) reset() {
	t.copied.Store(0)
	t.discovered.Store(0)
	t.listingDone.Store(false)
}

func (t *copyBinlogsTask) Execute(ctx context.Context) error {
	t.reset()

	copier, err := storage.NewCopier(t.cli, t.cli, storage.CopierOpt{Concurrency: _copyConcurrency})
	if err != nil {
		return fmt.Errorf("l0compact: create storage copier: %w", err)
	}

	g, subCtx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return t.scanBytes(subCtx)
	})
	g.Go(func() error {
		if err := copier.CopyPrefix(subCtx, t.srcPrefix, t.dstPrefix, storage.WithCopied(&t.copied)); err != nil {
			return fmt.Errorf("l0compact: copy src binlogs to dst: %w", err)
		}
		return nil
	})
	return g.Wait()
}

func (t *copyBinlogsTask) scanBytes(ctx context.Context) error {
	for attr, err := range t.cli.NewObjectIter(ctx, t.srcPrefix, true) {
		if err != nil {
			return fmt.Errorf("l0compact: scan src binlogs: %w", err)
		}
		if attr.IsDirPlaceholder() {
			continue
		}
		t.discovered.Add(attr.Length)
	}
	t.listingDone.Store(true)
	return nil
}

// foldL0Task clones srcInfo, folds every collection's L0 segments into
// per-data-segment deltalogs by exact PK membership, drops the L0 segments
// from the cloned metadata, and publishes the result to out.
type foldL0Task struct {
	cli     storage.Client
	srcDir  string
	dstDir  string
	srcInfo *backuppb.BackupInfo
	l0Count int
	total   int64
	out     task.SlotWriter[*backuppb.BackupInfo]

	nextID int64
	folded atomic.Int64
}

func (t *foldL0Task) Describe() string {
	return fmt.Sprintf("l0_segments=%d, target_segments=%d", t.l0Count, t.total)
}

func (t *foldL0Task) Meter() task.Meter {
	return task.Meter{
		Unit:       task.UnitObjects,
		Done:       t.folded.Load(),
		Total:      t.total,
		TotalExact: true,
		Phase:      "folding L0",
	}
}

func (t *foldL0Task) Execute(ctx context.Context) error {
	t.folded.Store(0)

	info := cloneBackupInfo(t.srcInfo)
	// New fold deltalogs share the deltaKey namespace with the copied source
	// deltalogs (which keep their original LogIds). Allocate above the highest
	// existing LogId so a new fold deltalog can never overwrite a copied one.
	t.nextID = maxLogID(info) + 1

	for _, coll := range info.GetCollectionBackups() {
		if err := t.foldCollection(ctx, coll); err != nil {
			return err
		}
	}
	dropL0(info)
	t.out.Set(info)
	return nil
}

func (t *foldL0Task) foldCollection(ctx context.Context, coll *backuppb.CollectionBackupInfo) error {
	pkFieldID, pkType, err := pkInfo(coll)
	if err != nil {
		return err
	}
	// Channel-level (all-partition) L0 deltalogs are shared by every partition on
	// the same vchannel. Build each vchannel's PK->ts map once and cache it so the
	// channel L0 is not re-downloaded/re-decoded once per partition (P× amplification).
	chanCache := map[string]map[PrimaryKey]uint64{}
	channelMapFor := func(vch string) (map[PrimaryKey]uint64, error) {
		if m, ok := chanCache[vch]; ok {
			return m, nil
		}
		var segs []*backuppb.SegmentBackupInfo
		for _, s := range coll.GetL0Segments() {
			if s.GetVChannel() == vch {
				segs = append(segs, s)
			}
		}
		m, err := t.buildDeleteMap(ctx, segs, pkType)
		if err != nil {
			return nil, err
		}
		chanCache[vch] = m
		return m, nil
	}

	// Gather L0 groups: channel-level (coll.L0Segments) fold into all partitions of
	// the same vchannel; partition-level (IsL0 in a partition) fold into that partition.
	for _, part := range coll.GetPartitionBackups() {
		targets := dataSegments(part) // non-L0 segments in this partition
		channelL0 := channelL0For(coll, targets)
		partL0 := partitionL0(part)
		if len(targets) == 0 || (len(channelL0) == 0 && len(partL0) == 0) {
			continue
		}
		// Partition-level L0 is specific to this partition: decode it here.
		delMap, err := t.buildDeleteMap(ctx, partL0, pkType)
		if err != nil {
			return err
		}
		// Merge each selected L0 channel once, keeping the max delete ts per PK.
		// The targets alone may not name all channels when metadata is incomplete.
		vchans := map[string]struct{}{}
		for _, seg := range channelL0 {
			vchans[seg.GetVChannel()] = struct{}{}
		}
		for vch := range vchans {
			cm, err := channelMapFor(vch)
			if err != nil {
				return err
			}
			for pk, ts := range cm {
				if cur, ok := delMap[pk]; !ok || ts > cur {
					delMap[pk] = ts
				}
			}
		}
		for _, seg := range targets {
			if err := t.foldIntoSegment(ctx, seg, delMap, pkFieldID, pkType); err != nil {
				return err
			}
			t.folded.Add(1)
		}
	}
	return nil
}

// buildDeleteMap reads all L0 deltalogs into pk -> ts, keeping the max delete ts
// per pk (delete-ts preservation, not last-write-wins on data).
func (t *foldL0Task) buildDeleteMap(ctx context.Context, l0segs []*backuppb.SegmentBackupInfo, pkType PKType) (map[PrimaryKey]uint64, error) {
	m := map[PrimaryKey]uint64{}
	for _, seg := range l0segs {
		kind, err := ClassifyVersion(seg.GetStorageVersion())
		if err != nil {
			return nil, err
		}
		for _, field := range seg.GetDeltalogs() {
			for _, bl := range field.GetBinlogs() {
				blob, err := storage.Read(ctx, t.cli, deltaKey(t.srcDir, seg, bl.GetLogId()))
				if err != nil {
					return nil, err
				}
				entries, err := ReadDeltalog(blob, kind, pkType)
				if err != nil {
					return nil, err
				}
				for _, e := range entries {
					if cur, ok := m[e.PK]; !ok || e.Ts > cur {
						m[e.PK] = e.Ts
					}
				}
			}
		}
	}
	return m, nil
}

// foldIntoSegment reads a data segment's PK column, keeps deletes for the PKs it
// actually contains, writes a per-segment deltalog to dstDir, and records it.
func (t *foldL0Task) foldIntoSegment(ctx context.Context, seg *backuppb.SegmentBackupInfo, delMap map[PrimaryKey]uint64, pkFieldID int64, pkType PKType) error {
	kind, err := ClassifyVersion(seg.GetStorageVersion())
	if err != nil {
		return err
	}
	pks, err := t.readSegmentPKs(ctx, seg, pkFieldID, kind, pkType)
	if err != nil {
		return err
	}
	var hits []DeleteEntry
	seen := map[PrimaryKey]struct{}{}
	for _, pk := range pks {
		ts, ok := delMap[pk]
		if !ok {
			continue
		}
		if _, dup := seen[pk]; dup {
			continue
		}
		seen[pk] = struct{}{}
		hits = append(hits, DeleteEntry{PK: pk, Ts: ts})
	}
	if len(hits) == 0 {
		return nil
	}
	// The deltalog is always written in the v1 legacy envelope format regardless
	// of the segment's storage version: Milvus's bulk-insert/import reads a
	// segment's deltalogs with the v1 binlog reader (magic 0xfffabc) even on the
	// v2 restore path, so a bare v2 parquet deltalog fails "parse magic number".
	// (Insert data is still read per the segment version; only deltalogs are v1.)
	blob, err := WriteDeltalog(hits, KindV1, pkType)
	if err != nil {
		return err
	}
	logID := t.nextID
	t.nextID++
	key := deltaKey(t.dstDir, seg, logID)
	if err := storage.Write(ctx, t.cli, key, blob); err != nil {
		return err
	}
	// Unlike copied entries (whose LogPath is the original Milvus source path),
	// this newly folded deltalog only exists inside the backup, so LogPath holds
	// its backup object key. Restore reconstructs delta paths from the backup dir
	// and never reads LogPath, so this is inert for restore.
	seg.Deltalogs = append(seg.GetDeltalogs(), &backuppb.FieldBinlog{
		FieldID: 0,
		Binlogs: []*backuppb.Binlog{{LogId: logID, LogPath: key, LogSize: int64(len(blob))}},
	})
	return nil
}

// readSegmentPKs reads a data segment's primary-key column.
//   - v1: read the FieldBinlog whose FieldID == pkFieldID (PK is column 0).
//   - v2: read column-group parquets ONE file at a time and stop at the first
//     group that carries the PK column; within that file only the PK column is
//     decoded (ReadParquetColumnByFieldID projects it), so the group's other
//     columns (incl. large vector columns) are never materialized into arrow.
//     Note storage.Read still buffers the whole group object in memory first — a
//     fully streaming/ranged read is a follow-up (needs ranged object-store reads).
func (t *foldL0Task) readSegmentPKs(ctx context.Context, seg *backuppb.SegmentBackupInfo, pkFieldID int64, kind StorageKind, pkType PKType) ([]PrimaryKey, error) {
	if kind == KindV1 {
		var blobs [][]byte
		for _, f := range seg.GetBinlogs() {
			if f.GetFieldID() != pkFieldID {
				continue
			}
			for _, bl := range f.GetBinlogs() {
				b, err := storage.Read(ctx, t.cli, insertKey(t.srcDir, seg, f.GetFieldID(), bl.GetLogId()))
				if err != nil {
					return nil, err
				}
				blobs = append(blobs, b)
			}
		}
		// Mirror the v2 branch: a missing PK binlog must be an error, not a silent
		// empty result. Otherwise fold produces 0 hits, no deltalog is written, yet
		// dropL0 still removes the L0 segment — silently losing delete semantics.
		if len(blobs) == 0 {
			return nil, fmt.Errorf("l0compact: PK field %d has no insert binlog in segment %d", pkFieldID, seg.GetSegmentId())
		}
		return ReadInsertPK(blobs, kind, pkFieldID, pkType)
	}
	// v2: probe one group file at a time; the PK column lives in exactly one
	// column group, so once a group is found to carry it, read the rest of that
	// group's files and stop (never touch the remaining groups).
	var out []PrimaryKey
	for _, fb := range seg.GetBinlogs() {
		groupHasPK := false
		for _, bl := range fb.GetBinlogs() {
			blob, err := storage.Read(ctx, t.cli, insertKey(t.srcDir, seg, fb.GetFieldID(), bl.GetLogId()))
			if err != nil {
				return nil, err
			}
			pks, ok, err := ReadParquetColumnByFieldID(blob, pkFieldID, pkType)
			if err != nil {
				return nil, err
			}
			if !ok {
				break // this group lacks the PK column; move to the next group
			}
			groupHasPK = true
			out = append(out, pks...)
		}
		if groupHasPK {
			return out, nil
		}
	}
	return nil, fmt.Errorf("l0compact: PK field %d not found in any insert group parquet", pkFieldID)
}

// cleanupL0OrphansTask deletes the copied L0 delta prefixes under dstDir.
// Best-effort: an orphan is only wasted space, so a delete failure warns
// rather than failing the whole run.
type cleanupL0OrphansTask struct {
	cli    storage.Client
	dstDir string
	l0segs []*backuppb.SegmentBackupInfo
}

func (t *cleanupL0OrphansTask) Describe() string {
	return fmt.Sprintf("l0_segments=%d", len(t.l0segs))
}

func (t *cleanupL0OrphansTask) Execute(ctx context.Context) error {
	for _, seg := range t.l0segs {
		dir := deltaDir(t.dstDir, seg)
		if err := storage.DeletePrefix(ctx, t.cli, dir); err != nil {
			log.Warn("l0compact: delete orphaned L0 delta objects",
				zap.Int64("segment_id", seg.GetSegmentId()), zap.String("dir", dir), zap.Error(err))
		}
	}
	return nil
}

// writeMetaTask reads the folded backup metadata from meta, assigns a fresh
// backup identity, and writes the destination backup metadata.
type writeMetaTask struct {
	cli    storage.Client
	dstDir string
	meta   task.SlotReader[*backuppb.BackupInfo]
}

func (t *writeMetaTask) Describe() string {
	return fmt.Sprintf("dst=%s", storage.Location(t.cli, mpath.MetaDir(t.dstDir)))
}

func (t *writeMetaTask) Execute(ctx context.Context) error {
	info, err := t.meta.Get()
	if err != nil {
		return fmt.Errorf("l0compact: read folded meta: %w", err)
	}
	// The destination is a distinct backup: give it the output name and a fresh
	// id so `list` doesn't show two backups with the source's identity.
	info.Name = path.Base(t.dstDir)
	info.Id = uuid.NewString()
	if err := meta.Write(ctx, t.cli, t.dstDir, info); err != nil {
		return fmt.Errorf("l0compact: write dst meta: %w", err)
	}
	return nil
}

func cloneBackupInfo(src *backuppb.BackupInfo) *backuppb.BackupInfo {
	if src == nil {
		return &backuppb.BackupInfo{}
	}
	return protoadapt.MessageV1Of(proto.Clone(protoadapt.MessageV2Of(src))).(*backuppb.BackupInfo)
}

func countFoldSegments(info *backuppb.BackupInfo) int64 {
	var total int64
	for _, coll := range info.GetCollectionBackups() {
		for _, part := range coll.GetPartitionBackups() {
			targets := dataSegments(part)
			if len(targets) == 0 {
				continue
			}
			if len(channelL0For(coll, targets)) == 0 && len(partitionL0(part)) == 0 {
				continue
			}
			total += int64(len(targets))
		}
	}
	return total
}

// maxLogID returns the highest LogId across every segment's insert binlogs and
// deltalogs (including collection-level L0 segments) in the backup meta.
func maxLogID(info *backuppb.BackupInfo) int64 {
	var max int64
	scan := func(seg *backuppb.SegmentBackupInfo) {
		for _, f := range seg.GetBinlogs() {
			for _, bl := range f.GetBinlogs() {
				if bl.GetLogId() > max {
					max = bl.GetLogId()
				}
			}
		}
		for _, f := range seg.GetDeltalogs() {
			for _, bl := range f.GetBinlogs() {
				if bl.GetLogId() > max {
					max = bl.GetLogId()
				}
			}
		}
	}
	for _, coll := range info.GetCollectionBackups() {
		for _, seg := range coll.GetL0Segments() {
			scan(seg)
		}
		for _, part := range coll.GetPartitionBackups() {
			for _, seg := range part.GetSegmentBackups() {
				scan(seg)
			}
		}
	}
	return max
}

// pkInfo returns the primary-key field id and PKType from the collection schema.
func pkInfo(coll *backuppb.CollectionBackupInfo) (int64, PKType, error) {
	for _, f := range coll.GetSchema().GetFields() {
		if f.GetIsPrimaryKey() {
			t, err := PKTypeFromDataType(int32(f.GetDataType()))
			return f.GetFieldID(), t, err
		}
	}
	return 0, 0, fmt.Errorf("l0compact: collection %d has no primary key field", coll.GetCollectionId())
}

func dataSegments(part *backuppb.PartitionBackupInfo) []*backuppb.SegmentBackupInfo {
	var out []*backuppb.SegmentBackupInfo
	for _, s := range part.GetSegmentBackups() {
		if !s.GetIsL0() {
			out = append(out, s)
		}
	}
	return out
}

// allL0Segments returns every L0 segment in the backup: collection-level
// (coll.L0Segments) and partition-level (IsL0 within a partition).
func allL0Segments(info *backuppb.BackupInfo) []*backuppb.SegmentBackupInfo {
	var out []*backuppb.SegmentBackupInfo
	for _, coll := range info.GetCollectionBackups() {
		out = append(out, coll.GetL0Segments()...)
		for _, part := range coll.GetPartitionBackups() {
			out = append(out, partitionL0(part)...)
		}
	}
	return out
}

func partitionL0(part *backuppb.PartitionBackupInfo) []*backuppb.SegmentBackupInfo {
	var out []*backuppb.SegmentBackupInfo
	for _, s := range part.GetSegmentBackups() {
		if s.GetIsL0() {
			out = append(out, s)
		}
	}
	return out
}

// channelL0For returns collection-level (all-partition) L0 segments whose vchannel
// matches a target. A missing vchannel on either side prevents pruning:
// foldIntoSegment still checks each delete against the segment's actual PKs.
func channelL0For(coll *backuppb.CollectionBackupInfo, targets []*backuppb.SegmentBackupInfo) []*backuppb.SegmentBackupInfo {
	vch := map[string]struct{}{}
	for _, s := range targets {
		if s.GetVChannel() == "" {
			return coll.GetL0Segments()
		}
		vch[s.GetVChannel()] = struct{}{}
	}
	var out []*backuppb.SegmentBackupInfo
	for _, s := range coll.GetL0Segments() {
		if s.GetVChannel() == "" {
			return coll.GetL0Segments()
		}
		if _, ok := vch[s.GetVChannel()]; ok {
			out = append(out, s)
		}
	}
	return out
}

// insertKey / deltaKey reconstruct a backup object key from backupDir + segment
// identity. The stored Binlog.LogPath is the ORIGINAL milvus source path, not
// the backup's own key, so reads must reconstruct (mirroring backup's
// insertLogsAttrs/deltaLogAttrs and restore).
func insertKey(backupDir string, seg *backuppb.SegmentBackupInfo, fieldID, logID int64) string {
	opts := []mpath.Option{
		mpath.CollectionID(seg.GetCollectionId()), mpath.PartitionID(seg.GetPartitionId()),
		mpath.SegmentID(seg.GetSegmentId()),
	}
	// Group-less backups (old writers, GroupId == 0) store objects at
	// .../{coll}/{part}/{seg}/... with NO group element; mpath.GroupID(0) would
	// instead write a literal "0" element. Only add the group dir when GroupId != 0
	// (real v2: GroupId = seg id), matching how restore reconstructs these paths.
	if seg.GetGroupId() != 0 {
		opts = append(opts, mpath.GroupID(seg.GetGroupId()))
	}
	dir := mpath.BackupInsertLogDir(backupDir, opts...)
	return mpath.Join(dir, mpath.FieldID(fieldID), mpath.LogID(logID))
}

// deltaDir returns the delta_log directory (prefix, no LogID) for a segment.
func deltaDir(backupDir string, seg *backuppb.SegmentBackupInfo) string {
	opts := []mpath.Option{
		mpath.CollectionID(seg.GetCollectionId()), mpath.PartitionID(seg.GetPartitionId()),
		mpath.SegmentID(seg.GetSegmentId()),
	}
	// Same group-less handling as insertKey: only add the group dir when
	// GroupId != 0. Collection-level L0 (allPartition) and old group-less
	// backups have GroupId == 0 and store deltalogs without a group element.
	if seg.GetGroupId() != 0 {
		opts = append(opts, mpath.GroupID(seg.GetGroupId()))
	}
	return mpath.BackupDeltaLogDir(backupDir, opts...)
}

func deltaKey(backupDir string, seg *backuppb.SegmentBackupInfo, logID int64) string {
	return mpath.Join(deltaDir(backupDir, seg), mpath.LogID(logID))
}
