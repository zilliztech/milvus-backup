package backup

import (
	"context"
	"encoding/json"
	"fmt"

	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/task"
)

var (
	_ task.Executor  = (*writeMetaTask)(nil)
	_ task.Describer = (*writeMetaTask)(nil)
)

type writeMetaTask struct {
	backupStorage    storage.Client
	backupDir        string
	format           string
	backupIndexExtra bool
	metaBuilder      *metaBuilder
	logger           *zap.Logger
}

func (t *writeMetaTask) Describe() string {
	loc := storage.Location(t.backupStorage, t.backupDir)
	if loc == "" {
		return ""
	}
	return fmt.Sprintf("dest=%s", loc)
}

func (t *writeMetaTask) Execute(ctx context.Context) error {
	if !t.backupIndexExtra && t.format != meta.FormatSnapshot {
		if affected := t.metaBuilder.dynamicSchemaCollections(); len(affected) > 0 {
			t.logger.Warn("dynamic field not recorded, this backup cannot serve a secondary restore",
				zap.Strings("collections_with_dynamic_schema", affected),
				zap.String("reason", "index extra info is off, so there is no etcd client to read $meta with"),
				zap.String("enable_with", "--backup_index_extra, or with_index_extra in the REST create request"))
		}
	}

	t.logger.Info("start write meta")

	type metaEntry struct {
		Type mpath.MetaType
		Fn   func() ([]byte, error)
	}

	entries := []metaEntry{
		{Type: mpath.BackupMeta, Fn: t.metaBuilder.buildBackupMeta},
		{Type: mpath.CollectionMeta, Fn: t.metaBuilder.buildCollectionMeta},
	}
	// The snapshot format has no segments, so the partition and segment files have
	// nothing to hold. meta.Write makes the same call for the same reason: writing them
	// empty would add a read path through levelToTree, which derives a collection's
	// size by summing segments.
	if t.format != meta.FormatSnapshot {
		entries = append(entries,
			metaEntry{Type: mpath.PartitionMeta, Fn: t.metaBuilder.buildPartitionMeta},
			metaEntry{Type: mpath.SegmentMeta, Fn: t.metaBuilder.buildSegmentMeta})
	}
	entries = append(entries, metaEntry{Type: mpath.FullMeta, Fn: t.metaBuilder.buildFullMeta})

	for _, entry := range entries {
		data, err := entry.Fn()
		if err != nil {
			return fmt.Errorf("backup: build %s meta: %w", entry.Type, err)
		}
		err = storage.Write(ctx, t.backupStorage, mpath.MetaKey(t.backupDir, entry.Type), data)
		if err != nil {
			return fmt.Errorf("backup: write %s meta: %w", entry.Type, err)
		}
	}

	t.logger.Info("finish write meta")
	return nil
}

func (builder *metaBuilder) buildBackupMeta() ([]byte, error) {
	builder.mu.Lock()
	defer builder.mu.Unlock()

	if err := builder.checkDrained(); err != nil {
		return nil, err
	}

	info := &backuppb.BackupInfo{
		Id:              builder.data.GetId(),
		Name:            builder.data.GetName(),
		Format:          builder.data.GetFormat(),
		BackupTimestamp: builder.data.GetBackupTimestamp(),
		Size:            builder.data.GetSize(),
		MilvusVersion:   builder.data.GetMilvusVersion(),
	}

	data, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}

	return data, nil
}

func (builder *metaBuilder) buildFullMeta() ([]byte, error) {
	builder.mu.Lock()
	defer builder.mu.Unlock()

	if err := builder.checkDrained(); err != nil {
		return nil, err
	}

	data, err := json.Marshal(builder.data)
	if err != nil {
		return nil, fmt.Errorf("backup: build full meta: %w", err)
	}

	return data, nil
}

func (builder *metaBuilder) buildCollectionMeta() ([]byte, error) {
	builder.mu.Lock()
	defer builder.mu.Unlock()

	if err := builder.checkDrained(); err != nil {
		return nil, err
	}

	// Shallow-copy each collection, keep partition metadata but strip all segment data.
	// Segments are stored separately in segment_meta.json and full_meta.json.
	stripped := make([]*backuppb.CollectionBackupInfo, 0, len(builder.data.GetCollectionBackups()))
	for _, coll := range builder.data.GetCollectionBackups() {
		c := *coll
		c.L0Segments = nil
		strippedParts := make([]*backuppb.PartitionBackupInfo, 0, len(coll.GetPartitionBackups()))
		for _, part := range coll.GetPartitionBackups() {
			p := *part
			p.SegmentBackups = nil
			strippedParts = append(strippedParts, &p)
		}
		c.PartitionBackups = strippedParts
		stripped = append(stripped, &c)
	}

	info := &backuppb.CollectionLevelBackupInfo{Infos: stripped}
	data, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("backup: build collection meta: %w", err)
	}

	return data, nil
}

func (builder *metaBuilder) buildPartitionMeta() ([]byte, error) {
	builder.mu.Lock()
	defer builder.mu.Unlock()

	if err := builder.checkDrained(); err != nil {
		return nil, err
	}

	// Shallow-copy each partition and strip nested segment data.
	partitions := make([]*backuppb.PartitionBackupInfo, 0)
	for _, coll := range builder.data.GetCollectionBackups() {
		for _, part := range coll.GetPartitionBackups() {
			p := *part
			p.SegmentBackups = nil
			partitions = append(partitions, &p)
		}
	}

	info := &backuppb.PartitionLevelBackupInfo{Infos: partitions}
	data, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("backup: build partition meta: %w", err)
	}

	return data, nil
}

func (builder *metaBuilder) buildSegmentMeta() ([]byte, error) {
	builder.mu.Lock()
	defer builder.mu.Unlock()

	if err := builder.checkDrained(); err != nil {
		return nil, err
	}

	segments := make([]*backuppb.SegmentBackupInfo, 0)
	for _, collection := range builder.data.GetCollectionBackups() {
		for _, partition := range collection.GetPartitionBackups() {
			segments = append(segments, partition.GetSegmentBackups()...)
		}
	}

	info := &backuppb.SegmentLevelBackupInfo{Infos: segments}
	data, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("backup: build segment meta: %w", err)
	}

	return data, nil
}
