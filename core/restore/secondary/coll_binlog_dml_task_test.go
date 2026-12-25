package secondary

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

// recordingStream records all messages sent in order. Send runs the caller's
// build callback under s.mu and stamps every returned message with the same
// wire time-tick, mirroring the real StreamClient.
type recordingStream struct {
	mu    sync.Mutex
	ttCtr uint64 // guarded by mu
	msgs  []*commonpb.ImmutableMessage
}

func (s *recordingStream) Send(_ context.Context, _ string, build func(ts uint64) []message.MutableMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.ttCtr++
	bodyTS := s.ttCtr
	msgs := build(bodyTS)
	for i, msg := range msgs {
		wireTS := bodyTS
		if i > 0 {
			s.ttCtr++
			wireTS = s.ttCtr
		}
		imm := msg.WithTimeTick(wireTS).
			WithLastConfirmed(milvus.NewFakeMessageID(wireTS, message.WALNameKafka)).
			IntoImmutableMessage(milvus.NewFakeMessageID(wireTS, message.WALNameKafka)).
			IntoImmutableMessageProto()
		s.msgs = append(s.msgs, imm)
	}
	return nil
}

func (s *recordingStream) Forward(_ context.Context, _ string, msgs ...*commonpb.ImmutableMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, msgs...)
	return nil
}

func (s *recordingStream) WaitConfirm(context.Context) error { return nil }
func (s *recordingStream) Close()                            {}

func (s *recordingStream) messagesByType(messageType string) []*commonpb.ImmutableMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	var result []*commonpb.ImmutableMessage
	for _, msg := range s.msgs {
		if msg.GetProperties()["_t"] == messageType {
			result = append(result, msg)
		}
	}
	return result
}

// fakeRestful answers GetBulkInsertState with either a custom callback, a fixed
// state sequence (repeating the last entry once exhausted), or
// ImportStateCompleted by default.
type fakeRestful struct {
	milvus.Restful

	mu     sync.Mutex
	states []milvus.ImportState
	onCall func(jobID string) (*milvus.GetProcessResp, error)
	calls  int
}

func (r *fakeRestful) GetBulkInsertState(_ context.Context, _, jobID string) (*milvus.GetProcessResp, error) {
	r.mu.Lock()
	call := r.calls
	r.calls++
	onCall := r.onCall
	state := milvus.ImportStateCompleted
	if len(r.states) > 0 {
		state = r.states[min(call, len(r.states)-1)]
	}
	r.mu.Unlock()

	if onCall != nil {
		return onCall(jobID)
	}
	resp := &milvus.GetProcessResp{}
	resp.Data.State = string(state)
	return resp, nil
}

func (r *fakeRestful) callCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func newTestVChannels() []string {
	return []string{
		"rootcoord-dml_0_123v0",
		"rootcoord-dml_1_123v0",
	}
}

func newTestPchTS(vchannels []string) map[string]uint64 {
	pchTS := make(map[string]uint64)
	for _, vch := range vchannels {
		pch := funcutil.ToPhysicalChannel(vch)
		pchTS[pch] = 100
	}
	return pchTS
}

func newTestSchema() *backuppb.CollectionSchema {
	return &backuppb.CollectionSchema{
		Name: "test_coll",
		Fields: []*backuppb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				IsPrimaryKey: true,
				DataType:     backuppb.DataType_Int64,
			},
			{
				FieldID:  101,
				Name:     "vec",
				DataType: backuppb.DataType_FloatVector,
				TypeParams: []*backuppb.KeyValuePair{
					{Key: "dim", Value: "128"},
				},
			},
		},
	}
}

func newTestCollBackup(vchannels []string, partitions []*backuppb.PartitionBackupInfo, l0Segments []*backuppb.SegmentBackupInfo) *backuppb.CollectionBackupInfo {
	return &backuppb.CollectionBackupInfo{
		CollectionId:        123,
		DbName:              "default",
		CollectionName:      "test_coll",
		Schema:              newTestSchema(),
		VirtualChannelNames: vchannels,
		PartitionBackups:    partitions,
		L0Segments:          l0Segments,
	}
}

func newTestBinlogDMLTask(t *testing.T, collBackup *backuppb.CollectionBackupInfo, stream *recordingStream) *collBinlogDMLTask {
	vchannels := collBackup.GetVirtualChannelNames()

	storageMock := storagetest.NewMockClient(t)
	storageMock.EXPECT().
		NewObjectIter(mock.Anything, mock.Anything, false).
		Return(storagetest.NewMockObjectIterator(nil)).
		Maybe()

	return &collBinlogDMLTask{
		pchTS:         newTestPchTS(vchannels),
		collBackup:    collBackup,
		backupStorage: storageMock,
		backupDir:     "/backup",
		streamCli:     stream,
		restfulCli:    &fakeRestful{},
		logger:        zap.NewNop(),
	}
}

func TestExecute_EmptyPartitions(t *testing.T) {
	vchannels := newTestVChannels()

	partitions := []*backuppb.PartitionBackupInfo{
		{
			PartitionId:   1,
			PartitionName: "empty_part",
		},
	}

	collBackup := newTestCollBackup(vchannels, partitions, nil)
	stream := &recordingStream{}
	task := newTestBinlogDMLTask(t, collBackup, stream)

	prepareTestBinlogPlan(t, task)
	err := task.Execute(context.Background())
	require.NoError(t, err)
	assert.Empty(t, stream.msgs, "no messages should be sent for empty partitions")
}

// A job's wait has to start as it is submitted: the target keeps a finished job's
// record only briefly, so a wait deferred until every batch is out can find the
// early jobs already gone.
func TestSendBatchesWaitsFromSubmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vchannels := newTestVChannels()
		collBackup := newTestCollBackup(vchannels, nil, nil)
		stream := &recordingStream{}
		task := newTestBinlogDMLTask(t, collBackup, stream)

		started := make(chan struct{}, 8)
		task.restfulCli = &fakeRestful{onCall: func(string) (*milvus.GetProcessResp, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			resp := &milvus.GetProcessResp{}
			resp.Data.State = string(milvus.ImportStateCompleted)
			return resp, nil
		}}

		b := func(ts uint64, dir string) batch {
			return batch{timestamp: ts, partitionDirs: []partitionDir{{insertLogDir: dir}}, storageVersion: 2}
		}
		task.saved = &restoreplan.SecondaryCollection{}
		task.saved.Phases[0] = planImports(1, []batch{b(100, "/a")})
		task.saved.Phases[1] = planImports(1, []batch{b(200, "/b"), b(300, "/c")})
		task.progress = jobstate.NewSecondaryCollectionProgress(task.saved)

		g, ctx := errgroup.WithContext(context.Background())

		// Submit one batch and nothing else. Its wait has to get going on its own.
		n, err := task.sendBatches(ctx, g, 0)
		require.NoError(t, err)
		assert.Equal(t, 1, n)

		synctest.Wait()
		select {
		case <-started:
		default:
			assert.Fail(t, "the first job's wait had not started before any further batch was submitted")
		}

		n, err = task.sendBatches(ctx, g, 1)
		require.NoError(t, err)
		assert.Equal(t, 2, n)
		require.NoError(t, g.Wait())
		// 3 batches broadcast across 2 vchannels = 6 import messages.
		assert.Len(t, stream.msgs, 6)
	})
}

func TestCheckBulkInsertJob_Import2PCStates(t *testing.T) {
	vchannels := newTestVChannels()
	collBackup := newTestCollBackup(vchannels, nil, nil)

	t.Run("LegacyCompletedSendsNoCommit", func(t *testing.T) {
		stream := &recordingStream{}
		task := newTestBinlogDMLTask(t, collBackup, stream)
		task.restfulCli = &fakeRestful{states: []milvus.ImportState{milvus.ImportStateCompleted}}

		err := task.importJob().check(context.Background(), &jobstate.SecondaryImportProgress{JobID: 101}, "")
		require.NoError(t, err)
		assert.Empty(t, stream.messagesByType(strconv.Itoa(_commitImportMessageType)))
	})

	t.Run("UncommittedSendsOneCommitAndWaits", func(t *testing.T) {
		stream := &recordingStream{}
		restful := &fakeRestful{states: []milvus.ImportState{
			milvus.ImportStateUncommitted,
			milvus.ImportStateCompleted,
		}}
		task := newTestBinlogDMLTask(t, collBackup, stream)
		task.restfulCli = restful

		err := task.importJob().check(context.Background(), &jobstate.SecondaryImportProgress{JobID: 102}, "")
		require.NoError(t, err)
		assert.Equal(t, 2, restful.callCount())
		assert.Len(t, stream.messagesByType(strconv.Itoa(_commitImportMessageType)), len(vchannels))
	})

	t.Run("CommittingOnlyWaits", func(t *testing.T) {
		stream := &recordingStream{}
		restful := &fakeRestful{states: []milvus.ImportState{
			milvus.ImportStateCommitting,
			milvus.ImportStateCompleted,
		}}
		task := newTestBinlogDMLTask(t, collBackup, stream)
		task.restfulCli = restful

		err := task.importJob().check(context.Background(), &jobstate.SecondaryImportProgress{JobID: 103}, "")
		require.NoError(t, err)
		assert.Equal(t, 2, restful.callCount())
		assert.Empty(t, stream.messagesByType(strconv.Itoa(_commitImportMessageType)))
	})
}

func TestSendImportMsg_DisablesAutoCommit(t *testing.T) {
	vchannels := newTestVChannels()
	collBackup := newTestCollBackup(vchannels, nil, nil)
	stream := &recordingStream{}
	task := newTestBinlogDMLTask(t, collBackup, stream)

	err := task.sendImportMsg(context.Background(), 123, 1, batch{
		timestamp:      100,
		storageVersion: 2,
		partitionDirs:  []partitionDir{{insertLogDir: "/insert"}},
	})
	require.NoError(t, err)

	importMessages := stream.messagesByType(strconv.Itoa(int(message.MessageTypeImport)))
	require.NotEmpty(t, importMessages)
	importBody := &msgpb.ImportMsg{}
	require.NoError(t, proto.Unmarshal(importMessages[0].GetPayload(), importBody))
	assert.Equal(t, "false", importBody.GetOptions()["auto_commit"])
}

func TestSendCommitImportMsg_WireCompatibilityAndFanout(t *testing.T) {
	vchannels := newTestVChannels()
	collBackup := newTestCollBackup(vchannels, nil, nil)
	stream := &recordingStream{}
	task := newTestBinlogDMLTask(t, collBackup, stream)
	jobID := int64(456)

	err := task.importJob().sendCommitMsg(context.Background(), jobID)
	require.NoError(t, err)

	commitMessages := stream.messagesByType(strconv.Itoa(_commitImportMessageType))
	require.Len(t, commitMessages, len(vchannels))
	for i, msg := range commitMessages {
		properties := msg.GetProperties()
		assert.Equal(t, strconv.Itoa(_commitImportMessageType), properties["_t"])
		assert.Equal(t, strconv.Itoa(_commitImportMessageVersion), properties["_v"])
		assert.NotEmpty(t, properties["_h"])
		assert.NotEmpty(t, properties["_bh"])
		assert.Empty(t, msg.GetPayload())
		assert.Equal(t, vchannels[i], milvus.GetVch(msg))

		header, decodeErr := base64.StdEncoding.DecodeString(properties["_h"])
		require.NoError(t, decodeErr)
		fieldNumber, wireType, consumed := protowire.ConsumeTag(header)
		require.Greater(t, consumed, 0)
		assert.Equal(t, protowire.Number(1), fieldNumber)
		assert.Equal(t, protowire.VarintType, wireType)
		collectionID, valueBytes := protowire.ConsumeVarint(header[consumed:])
		require.Greater(t, valueBytes, 0)
		header = header[consumed+valueBytes:]
		fieldNumber, wireType, consumed = protowire.ConsumeTag(header)
		require.Greater(t, consumed, 0)
		assert.Equal(t, protowire.Number(2), fieldNumber)
		assert.Equal(t, protowire.VarintType, wireType)
		wireJobID, valueBytes := protowire.ConsumeVarint(header[consumed:])
		require.Greater(t, valueBytes, 0)
		assert.Empty(t, header[consumed+valueBytes:])
		assert.Equal(t, uint64(collBackup.GetCollectionId()), collectionID)
		assert.Equal(t, uint64(jobID), wireJobID)

		broadcastHeader := &messagespb.BroadcastHeader{}
		require.NoError(t, message.DecodeProto(properties["_bh"], broadcastHeader))
		assert.NotZero(t, broadcastHeader.GetBroadcastId())
		assert.Equal(t, vchannels, broadcastHeader.GetVchannels())
	}
}

func TestExecute_Import2PCPreservesPhaseAndTimestampOrdering(t *testing.T) {
	vchannels := newTestVChannels()
	partitions := []*backuppb.PartitionBackupInfo{
		{
			PartitionId:   1,
			PartitionName: "part1",
			SegmentBackups: []*backuppb.SegmentBackupInfo{
				{PartitionId: 1, VChannel: vchannels[0], GroupId: 1, Size: 100, StorageVersion: 2},
				{PartitionId: 1, VChannel: vchannels[0], GroupId: 2, Size: 100, IsL0: true, StorageVersion: 2},
			},
		},
	}
	allPartitionL0 := []*backuppb.SegmentBackupInfo{
		{PartitionId: 1, VChannel: vchannels[0], GroupId: 3, Size: 100, IsL0: true, StorageVersion: 2},
	}
	collBackup := newTestCollBackup(vchannels, partitions, allPartitionL0)
	stream := &recordingStream{}
	task := newTestBinlogDMLTask(t, collBackup, stream)

	var seenMu sync.Mutex
	seen := make(map[string]bool)
	task.restfulCli = &fakeRestful{onCall: func(jobID string) (*milvus.GetProcessResp, error) {
		seenMu.Lock()
		defer seenMu.Unlock()
		resp := &milvus.GetProcessResp{}
		if seen[jobID] {
			resp.Data.State = string(milvus.ImportStateCompleted)
		} else {
			seen[jobID] = true
			resp.Data.State = string(milvus.ImportStateUncommitted)
		}
		return resp, nil
	}}

	prepareTestBinlogPlan(t, task)
	err := task.Execute(context.Background())
	require.NoError(t, err)

	var messageTypes []string
	for _, msg := range stream.msgs {
		messageTypes = append(messageTypes, msg.GetProperties()["_t"])
	}
	importType := strconv.Itoa(int(message.MessageTypeImport))
	commitType := strconv.Itoa(_commitImportMessageType)
	assert.Equal(t, []string{
		importType, importType, commitType, commitType,
		importType, importType, commitType, commitType,
		importType, importType, commitType, commitType,
	}, messageTypes)

	// Verify real phase ordering from decoded payloads:
	// phase 0: non-L0 (backup=true, partition 1),
	// phase 1: partition-L0 (l0_import=true, partition 1),
	// phase 2: all-partition-L0 (l0_import=true, AllPartitionsID).
	bodies := importBodies(t, stream)
	require.Len(t, bodies, 3*len(vchannels))

	wantPhases := []struct {
		partitionID int64
		wantOpt     string
		absentOpt   string
	}{
		{partitionID: 1, wantOpt: "backup", absentOpt: "l0_import"},
		{partitionID: 1, wantOpt: "l0_import", absentOpt: "backup"},
		{partitionID: common.AllPartitionsID, wantOpt: "l0_import", absentOpt: "backup"},
	}
	for phase, want := range wantPhases {
		for ch := range len(vchannels) {
			body := bodies[phase*len(vchannels)+ch]
			assert.Equal(t, []int64{want.partitionID}, body.GetPartitionIDs(), "phase %d vchannel %d", phase, ch)
			assert.Equal(t, "true", body.GetOptions()[want.wantOpt], "phase %d vchannel %d", phase, ch)
			assert.NotContains(t, body.GetOptions(), want.absentOpt, "phase %d vchannel %d", phase, ch)
		}
	}
}

func newWaitJob(cli milvus.Restful) bulkInsertJob {
	return bulkInsertJob{
		dbName:     "default",
		restfulCli: cli,
		logger:     zap.NewNop(),
	}
}

// A job the target does not have reports an empty state, which is not a state
// the job can be in and never becomes one. The wait must end rather than poll
// for it forever.
func TestWaitBulkInsertStateUnknownJob(t *testing.T) {
	t.Run("AlwaysUnknownGivesUp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cli := &fakeRestful{states: []milvus.ImportState{""}}
			_, err := newWaitJob(cli).waitReadyToCommit(context.Background(), 4242)
			require.Error(t, err)
			assert.ErrorContains(t, err, "does not know import job 4242")
			// Success and failure are dropped alike, so neither may be claimed here.
			assert.ErrorContains(t, err, "cannot be confirmed either way")
			assert.ErrorContains(t, err, "dataCoord.import.taskRetention")
			assert.NotContains(t, err.Error(), "deploy a new secondary")
		})
	})

	t.Run("SlowToAppearWaitsUntilKnown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Empty for a few polls, well inside the window, then a real state.
			cli := &fakeRestful{states: []milvus.ImportState{"", "", "", milvus.ImportStateCompleted}}
			state, err := newWaitJob(cli).waitReadyToCommit(context.Background(), 7)
			require.NoError(t, err)
			assert.Equal(t, milvus.ImportStateCompleted, state)
			assert.Equal(t, 4, cli.callCount())
		})
	})

	t.Run("WindowRestartsOnceKnown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Two 15-poll empty stretches (45s each) separated by a known state:
			// cumulative elapsed time exceeds the 1m window, so passing proves
			// unknownSince resets once the job becomes known again.
			unknown := slices.Repeat([]milvus.ImportState{""}, 15)
			states := slices.Concat(unknown, []milvus.ImportState{milvus.ImportStatePending}, unknown, []milvus.ImportState{milvus.ImportStateCompleted})

			cli := &fakeRestful{states: states}
			state, err := newWaitJob(cli).waitReadyToCommit(context.Background(), 9)
			require.NoError(t, err)
			assert.Equal(t, milvus.ImportStateCompleted, state)
			assert.Equal(t, len(states), cli.callCount())
		})
	})

	t.Run("FailedJobReportsOwnReason", func(t *testing.T) {
		cli := &fakeRestful{states: []milvus.ImportState{milvus.ImportStateFailed}}
		_, err := newWaitJob(cli).waitReadyToCommit(context.Background(), 11)
		require.Error(t, err)
		assert.ErrorContains(t, err, "bulk insert failed")
	})
}

func prepareTestBinlogPlan(t *testing.T, task *collBinlogDMLTask) {
	t.Helper()
	plan, err := task.plan(t.Context())
	require.NoError(t, err)
	task.saved = plan
	task.progress = jobstate.NewSecondaryCollectionProgress(plan)
}

func TestBinlogExecuteRequiresPreparedPlanAndProgress(t *testing.T) {
	task := &collBinlogDMLTask{logger: zap.NewNop(), collBackup: &backuppb.CollectionBackupInfo{CollectionId: 42}}
	assert.ErrorContains(t, task.Execute(t.Context()), "collection 42")
	task.saved = &restoreplan.SecondaryCollection{}
	assert.ErrorContains(t, task.Execute(t.Context()), "collection 42")
}

type fakeStagingCopier struct {
	copyPrefixFn func(ctx context.Context, srcPrefix, destPrefix string, opts ...storage.CopyOpt) error
}

func (f *fakeStagingCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...storage.CopyOpt) error {
	if f.copyPrefixFn != nil {
		return f.copyPrefixFn(ctx, srcPrefix, destPrefix, opts...)
	}
	return nil
}

func (f *fakeStagingCopier) CopyObjects(context.Context, []storage.CopyAttr, ...storage.CopyOpt) error {
	return nil
}

func newMockStorageWithConfig(t *testing.T, conf storage.Config) *storagetest.MockClient {
	t.Helper()
	cli := storagetest.NewMockClient(t)
	cli.EXPECT().Config().Return(conf).Maybe()
	return cli
}

func TestNeedStaging(t *testing.T) {
	same := storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus"}
	diffBucket := storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "backup"}
	diffBackend := storage.Config{Provider: cfg.ProviderS3, Endpoint: "s3.amazonaws.com", Bucket: "milvus"}

	mockOrNil := func(t *testing.T, c *storage.Config) storage.Client {
		if c == nil {
			return nil
		}
		return newMockStorageWithConfig(t, *c)
	}

	cases := []struct {
		name   string
		backup *storage.Config
		milvus *storage.Config
		mode   storage.CopyMode
		want   bool
	}{
		{name: "NilMilvusStorage", backup: &same, milvus: nil, mode: storage.CopyModeStreaming, want: false},
		{name: "NilBackupStorage", backup: nil, milvus: &same, mode: storage.CopyModeStreaming, want: false},
		{name: "SameBackendAndBucketAuto", backup: &same, milvus: &same, mode: storage.CopyModeAuto, want: false},
		{name: "SameBackendAndBucketStreaming", backup: &same, milvus: &same, mode: storage.CopyModeStreaming, want: true},
		{name: "SameBackendDifferentBucket", backup: &diffBucket, milvus: &same, mode: storage.CopyModeAuto, want: true},
		{name: "DifferentBackendSameBucket", backup: &diffBackend, milvus: &same, mode: storage.CopyModeAuto, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			task := &collBinlogDMLTask{
				backupStorage: mockOrNil(t, tc.backup),
				milvusStorage: mockOrNil(t, tc.milvus),
				copyMode:      tc.mode,
			}
			assert.Equal(t, tc.want, task.needStaging())
		})
	}
}

func TestStageBatch(t *testing.T) {
	t.Run("StagesAndVerifiesInsertAndDeltaDirs", func(t *testing.T) {
		ctx := t.Context()
		local, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		copier, err := storage.NewCopier(local, local, storage.CopierOpt{Mode: storage.CopyModeStreaming, Concurrency: 2})
		require.NoError(t, err)

		backupDir, milvusRoot := t.TempDir(), t.TempDir()
		insert1 := mpath.BackupInsertLogDir(backupDir, mpath.CollectionID(123), mpath.PartitionID(10), mpath.GroupID(1))
		delta1 := mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(123), mpath.PartitionID(10), mpath.GroupID(1))
		delta2 := mpath.BackupDeltaLogDir(backupDir, mpath.CollectionID(123), mpath.PartitionID(10), mpath.SegmentID(99))
		for file, content := range map[string]string{
			filepath.Join(insert1, "100", "1001"): "insert-payload",
			filepath.Join(delta1, "log"):          "delta-payload-1",
			filepath.Join(delta2, "log"):          "l0-delta-payload",
		} {
			require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o755))
			require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
		}

		task := &collBinlogDMLTask{
			backupStorage: local, backupDir: backupDir,
			milvusStorage: local, milvusRootPath: milvusRoot,
			copyMode: storage.CopyModeStreaming, copier: copier, logger: zap.NewNop(),
		}
		const tempDir = "restore-temp-job-default-test_coll/"
		got, err := task.stageBatch(ctx, batch{
			timestamp:      420,
			storageVersion: 2,
			partitionDirs: []partitionDir{
				{insertLogDir: insert1, deltaLogDir: delta1, size: 100},
				{deltaLogDir: delta2, size: 50},
			},
		}, tempDir)
		require.NoError(t, err)
		assert.Equal(t, uint64(420), got.timestamp)
		assert.Equal(t, int64(2), got.storageVersion)
		require.Len(t, got.partitionDirs, 2)
		assert.Empty(t, got.partitionDirs[1].insertLogDir)

		for dir, want := range map[string][2]string{
			got.partitionDirs[0].insertLogDir: {filepath.Join("100", "1001"), "insert-payload"},
			got.partitionDirs[0].deltaLogDir:  {"log", "delta-payload-1"},
			got.partitionDirs[1].deltaLogDir:  {"log", "l0-delta-payload"},
		} {
			assert.Contains(t, dir, tempDir)
			data, readErr := os.ReadFile(filepath.Join(milvusRoot, dir, want[0]))
			require.NoError(t, readErr)
			assert.Equal(t, want[1], string(data))
		}
	})

	t.Run("NilCopier", func(t *testing.T) {
		task := &collBinlogDMLTask{backupDir: "bk/", logger: zap.NewNop()}
		_, err := task.stageBatch(t.Context(), batch{partitionDirs: []partitionDir{{insertLogDir: "bk/insert/"}}}, "restore-temp/")
		require.Error(t, err)
		assert.ErrorContains(t, err, "storage copier is nil")
	})

	t.Run("CopyErrorAbortsBeforeDeltaWithoutVerify", func(t *testing.T) {
		// Mock clients carry no NewObjectIter expectation, so any verify listing fails the test.
		src := newMockStorageWithConfig(t, storage.Config{Provider: cfg.ProviderMinio, Bucket: "backup"})
		dest := newMockStorageWithConfig(t, storage.Config{Provider: cfg.ProviderMinio, Bucket: "milvus"})
		var calls int
		var gotSrc, gotDest string
		task := &collBinlogDMLTask{
			backupStorage: src, backupDir: "bk/", milvusStorage: dest, logger: zap.NewNop(),
			copier: &fakeStagingCopier{copyPrefixFn: func(_ context.Context, srcPrefix, destPrefix string, _ ...storage.CopyOpt) error {
				calls++
				gotSrc, gotDest = srcPrefix, destPrefix
				return errors.New("stream upload failed")
			}},
		}
		_, err := task.stageBatch(t.Context(), batch{
			partitionDirs: []partitionDir{{insertLogDir: "bk/insert/", deltaLogDir: "bk/delta/"}},
		}, "restore-temp/")
		require.Error(t, err)
		assert.ErrorContains(t, err, "secondary: stage insert log dir")
		assert.ErrorContains(t, err, "stream upload failed")
		assert.Equal(t, 1, calls)
		assert.Equal(t, "bk/insert/", gotSrc)
		assert.Equal(t, "restore-temp/insert/", gotDest)
	})

	t.Run("VerifyFailure", func(t *testing.T) {
		ctx := t.Context()
		local, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		backupDir := t.TempDir()
		srcDir := filepath.Join(backupDir, "binlogs", "insert_log") + "/"
		require.NoError(t, os.MkdirAll(srcDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(srcDir, "seg1"), []byte("expected"), 0o600))

		task := &collBinlogDMLTask{
			backupStorage: local, backupDir: backupDir,
			milvusStorage: local, milvusRootPath: t.TempDir(),
			copier: &fakeStagingCopier{}, logger: zap.NewNop(),
		}
		_, err = task.stageBatch(ctx, batch{partitionDirs: []partitionDir{{insertLogDir: srcDir}}}, "restore-temp/")
		require.Error(t, err)
		assert.ErrorContains(t, err, "secondary: verify staged binlogs")
	})
}

func TestTaskStagingCopier(t *testing.T) {
	const pch = "src-rootcoord-dml_0"
	vch := pch + "_123v0"

	flush := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
		WithBroadcast([]string{pch + "_vcchan"}).MustBuildBroadcast().WithBroadcastID(1).SplitIntoMutableMessage()[0].
		WithTimeTick(100).WithLastConfirmed(milvus.NewFakeMessageID(100, message.WALNameKafka)).
		IntoImmutableMessage(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessageProto()
	rawFlush, err := proto.Marshal(flush)
	require.NoError(t, err)
	flushB64 := map[string]string{pch: base64.StdEncoding.EncodeToString(rawFlush)}

	newStagingTask := func(t *testing.T, params *cfg.Config, src, dest storage.Client, colls ...*backuppb.CollectionBackupInfo) *Task {
		t.Helper()
		task, err := NewTask(TaskArgs{
			TaskID:        "job",
			Params:        params,
			BackupDir:     "backups/bk/",
			BackupStorage: src,
			MilvusStorage: dest,
			Store:         jobstate.NewStore(),
			Backup: &backuppb.BackupInfo{
				Format:               meta.FormatBinlog,
				Name:                 "bk",
				PhysicalChannelNames: []string{pch},
				FlushAllMsgsBase64:   flushB64,
				CollectionBackups:    colls,
			},
		})
		require.NoError(t, err)
		return task
	}

	t.Run("MemoizesSingleCopierAcrossSavePlanAndCollections", func(t *testing.T) {
		src := newMockStorageWithConfig(t, storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "backup-bucket"})
		dest := newMockStorageWithConfig(t, storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket"})

		collA := newTestCollBackup([]string{vch}, nil, nil)
		collA.CollectionId, collA.CollectionName = 101, "coll_a"
		collB := newTestCollBackup([]string{vch}, nil, nil)
		collB.CollectionId, collB.CollectionName = 102, "coll_b"

		task := newStagingTask(t, cfg.New(), src, dest, collA, collB)
		require.NoError(t, task.savePlan(t.Context()))
		cp := task.copier
		require.NotNil(t, cp)
		assert.True(t, task.plan.Collections[101].StageBinlogs)
		assert.True(t, task.plan.Collections[102].StageBinlogs)

		factory, err := task.newCollDMLTaskFactory()
		require.NoError(t, err)
		assert.Same(t, cp, task.copier)

		dmlA, err := factory(collA)
		require.NoError(t, err)
		dmlB, err := factory(collB)
		require.NoError(t, err)
		assert.Same(t, cp, dmlA.(*collBinlogDMLTask).copier)
		assert.Same(t, cp, dmlB.(*collBinlogDMLTask).copier)
	})

	t.Run("NilCopierWhenStagingNotNeeded", func(t *testing.T) {
		same := storage.Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "shared-bucket"}
		inPlace := newStagingTask(t, cfg.New(), newMockStorageWithConfig(t, same), newMockStorageWithConfig(t, same))
		args, err := inPlace.binlogDMLTaskArgs()
		require.NoError(t, err)
		assert.Nil(t, args.Copier)
		assert.Nil(t, inPlace.copier)

		nilMilvus := newStagingTask(t, cfg.New(), newMockStorageWithConfig(t, same), nil)
		args, err = nilMilvus.binlogDMLTaskArgs()
		require.NoError(t, err)
		assert.Nil(t, args.Copier)
		assert.Nil(t, nilMilvus.copier)
	})

	t.Run("RejectsInvalidAndIncompatibleModes", func(t *testing.T) {
		badMode := cfg.New()
		badMode.Transfer.Mode.Val = "bogus"
		_, err := newStagingTask(t, badMode, nil, nil).binlogDMLTaskArgs()
		require.Error(t, err)
		assert.ErrorContains(t, err, "secondary: parse transfer mode")

		local, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
		require.NoError(t, err)
		s3Dest := newMockStorageWithConfig(t, storage.Config{Provider: cfg.ProviderS3, Endpoint: "s3.amazonaws.com", Region: "us-east-1", Bucket: "dest"})
		direct := cfg.New()
		direct.Transfer.Mode.Val = cfg.TransferDirect
		err = newStagingTask(t, direct, local, s3Dest).savePlan(t.Context())
		require.Error(t, err)
		assert.ErrorContains(t, err, "secondary: create storage copier")
	})
}
