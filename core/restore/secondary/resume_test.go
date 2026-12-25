package secondary

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/meta"
	"github.com/zilliztech/milvus-backup/internal/restoreplan"
	"github.com/zilliztech/milvus-backup/internal/snapshotbundle"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/mpath"
)

const resumePch = "src-rootcoord-dml_0"

type resumeTarget struct {
	preflightServer
	failFinalVerify bool
}

func (s *resumeTarget) Connect(context.Context, *milvuspb.ConnectRequest) (*milvuspb.ConnectResponse, error) {
	return &milvuspb.ConnectResponse{Status: &commonpb.Status{}, ServerInfo: &commonpb.ServerInfo{BuildTags: "3.0.6"}}, nil
}

func (s *resumeTarget) GetReplicateInfo(context.Context, *milvuspb.GetReplicateInfoRequest) (*milvuspb.GetReplicateInfoResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var tick uint64
	if len(s.ticks) > 0 {
		tick = s.ticks[len(s.ticks)-1]
	}
	return &milvuspb.GetReplicateInfoResponse{Checkpoint: &commonpb.ReplicateCheckpoint{ClusterId: "src", Pchannel: resumePch, TimeTick: tick}}, nil
}

func (s *resumeTarget) HasCollection(context.Context, *milvuspb.HasCollectionRequest) (*milvuspb.BoolResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failFinalVerify && len(s.ticks) > 0 && s.ticks[len(s.ticks)-1] == 100 {
		s.failFinalVerify = false
		return nil, fmt.Errorf("injected final verification failure")
	}
	return &milvuspb.BoolResponse{Status: &commonpb.Status{}, Value: len(s.ticks) > 0}, nil
}

func (s *resumeTarget) DescribeCollection(context.Context, *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
	return &milvuspb.DescribeCollectionResponse{Status: &commonpb.Status{}, CollectionID: 123}, nil
}

// Bundle bytes are local fixtures; the source URI advertised to Milvus is S3.
type bundleSource struct{ storage.Client }

func (b bundleSource) Config() storage.Config {
	return storage.Config{Provider: cfg.ProviderMinio, Bucket: "backup", Endpoint: "localhost:9000"}
}

func TestSecondaryChannelMappingRequiresResume(t *testing.T) {
	flush := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
		WithBroadcast([]string{resumePch + "_vcchan"}).MustBuildBroadcast().WithBroadcastID(77).SplitIntoMutableMessage()[0].
		WithTimeTick(100).WithLastConfirmed(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessage(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessageProto()
	raw, err := proto.Marshal(flush)
	require.NoError(t, err)
	for name, enableResume := range map[string]bool{"Default": false, "Resumable": true} {
		t.Run(name, func(t *testing.T) {
			task, err := NewTask(TaskArgs{TaskID: "job", EnableResume: enableResume, Store: jobstate.NewStore(), Params: cfg.New(), Backup: &backuppb.BackupInfo{Format: meta.FormatBinlog, PhysicalChannelNames: []string{resumePch}, FlushAllMsgsBase64: map[string]string{resumePch: base64.StdEncoding.EncodeToString(raw)}}})
			require.NoError(t, err)
			// The target has a checkpoint but omits its source channel name.
			task.targetChannels = map[string]string{"target": ""}
			err = task.savePlan(t.Context())
			if enableResume {
				assert.ErrorContains(t, err, "source channel mapping")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestSecondaryResumeImports(t *testing.T) {
	for _, tc := range []struct {
		name, format     string
		first, second    []string
		replace, success bool
	}{
		{"BinlogWithoutResume", meta.FormatBinlog, []string{"Failed"}, nil, false, false},
		{"BinlogPostCommitFailure", meta.FormatBinlog, []string{"Uncommitted", "Failed"}, []string{"Failed", "Uncommitted", "Completed"}, true, true},
		{"BinlogRecordedFailureQueryError", meta.FormatBinlog, []string{"Failed"}, []string{"query-error"}, false, false},
		{"SnapshotFinalVerification", meta.FormatSnapshot, []string{"Completed"}, nil, false, true},
		{"SnapshotPostCommitFailure", meta.FormatSnapshot, []string{"Uncommitted", "Failed"}, []string{"Failed", "Uncommitted", "Completed"}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			srv := &resumeTarget{failFinalVerify: tc.second == nil && tc.success}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			gs := grpc.NewServer()
			milvuspb.RegisterMilvusServiceServer(gs, srv)
			t.Cleanup(gs.Stop)
			go gs.Serve(listener)
			var mu sync.Mutex
			var staged string
			states := append(append([]string{}, tc.first...), tc.second...)
			var queried []string
			rs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				var req milvus.GetProgressReq
				if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
					return
				}
				queried = append(queried, req.JobId)
				w.Header().Set("Content-Type", "application/json")
				if len(states) == 0 {
					assert.Fail(t, "unexpected job query")
					fmt.Fprint(w, `{"message":"injected invalid query response"}`)
					return
				}
				state := states[0]
				states = states[1:]
				// Read the file while the resumed import is in progress, before cleanup.
				if staged != "" && len(queried) > len(tc.first) {
					data, err := os.ReadFile(staged)
					if assert.NoError(t, err) {
						if req.JobId != queried[0] {
							assert.Equal(t, "binlog", string(data))
						} else {
							assert.Equal(t, "broken", string(data))
						}
					}
				}
				if state == "query-error" {
					fmt.Fprint(w, `{"message":"injected invalid query response"}`)
				} else {
					fmt.Fprintf(w, `{"code":0,"data":{"state":%q}}`, state)
				}
			}))
			t.Cleanup(rs.Close)
			c := cfg.New()
			c.Restore.KeepTempFiles.Val = true // Independent secondary staging follows import progress.
			c.Restore.Persistence.Enabled.Val = true
			c.Restore.Persistence.Storage.Provider.Val = "local"
			c.Restore.Persistence.Storage.RootPath.Val = t.TempDir()
			c.Milvus.Grpc.Address.Val = "127.0.0.1"
			c.Milvus.Grpc.Port.Val = listener.Addr().(*net.TCPAddr).Port
			c.Milvus.Grpc.TLSMode.Val = cfg.TLSDisabled
			c.Milvus.Rest.Endpoint.Val = rs.URL
			c.Restore.Concurrency.Collections.Val = 1
			c.Transfer.Concurrency.Val = 1
			c.Backup.Storage.Provider.Val = cfg.ProviderLocal
			c.Milvus.Storage.Provider.Val = cfg.ProviderLocal
			root := t.TempDir()
			local, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
			require.NoError(t, err)
			src := local
			var binlogPath string
			vch := resumePch + "_123v0"
			coll := newTestCollBackup([]string{vch}, []*backuppb.PartitionBackupInfo{{PartitionId: 10, PartitionName: "p", SegmentBackups: []*backuppb.SegmentBackupInfo{{SegmentId: 20, PartitionId: 10, VChannel: vch, Size: 1}}}}, nil)
			if tc.format == meta.FormatSnapshot {
				coll.SnapshotBackup = &backuppb.SnapshotBackupInfo{MetadataPath: writeTestBundle(t, snapshotbundle.NewStorageStore(local), root, 123, 3, true)}
				src = bundleSource{local}
			} else {
				c.Transfer.Mode.Val = cfg.TransferStreaming
				c.Milvus.Storage.RootPath.Val = t.TempDir()
				dir := mpath.BackupInsertLogDir(root, mpath.CollectionID(123), mpath.PartitionID(10), mpath.GroupID(0))
				require.NoError(t, os.MkdirAll(dir, 0o755))
				binlogPath = filepath.Join(dir, "log")
				require.NoError(t, os.WriteFile(binlogPath, []byte("binlog"), 0o600))
			}
			flush := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
				WithBroadcast([]string{resumePch + "_vcchan"}).MustBuildBroadcast().WithBroadcastID(77).SplitIntoMutableMessage()[0].
				WithTimeTick(100).WithLastConfirmed(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessage(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessageProto()
			raw, err := proto.Marshal(flush)
			require.NoError(t, err)
			backup := &backuppb.BackupInfo{Format: tc.format, Name: "backup", PhysicalChannelNames: []string{resumePch}, ControlChannelName: resumePch + "_vcchan", FlushAllMsgsBase64: map[string]string{resumePch: base64.StdEncoding.EncodeToString(raw)}, DatabaseBackups: []*backuppb.DatabaseBackupInfo{{DbId: 1, DbName: "default"}}, CollectionBackups: []*backuppb.CollectionBackupInfo{coll}}
			store := jobstate.NewStore()
			store.ConfigurePersistence(c.Restore.Persistence)
			enableResume := tc.name != "BinlogWithoutResume"
			task, err := NewTask(TaskArgs{TaskID: "job", EnableResume: enableResume, SourceClusterID: "src", TargetClusterID: "tgt", Params: c, BackupDir: root, Backup: backup, BackupStorage: src, MilvusStorage: src, Store: store})
			require.NoError(t, err)
			result, err := task.ExecuteWithResult(ctx)
			require.Error(t, err)
			require.Equal(t, enableResume, result.EnableResume, "%v", err)
			if !enableResume {
				assert.ErrorContains(t, err, "bulk insert failed")
				assert.Nil(t, task.Tracker().SecondaryProgress())
				_, _, err := store.StartResume("job")
				assert.ErrorIs(t, err, jobstate.ErrRestoreConflict)
				_, _, err = store.StartCleanup("job")
				assert.ErrorIs(t, err, jobstate.ErrRestoreConflict)
				relative, err := filepath.Rel(root, binlogPath)
				require.NoError(t, err)
				dir := filepath.Join(c.Milvus.Storage.RootPath.Val, "restore-temp-job-default-test_coll")
				assert.NoDirExists(t, dir)
				assert.NoFileExists(t, filepath.Join(dir, relative))
				assert.FileExists(t, binlogPath)
				return
			}
			store = jobstate.NewStore()
			store.ConfigurePersistence(c.Restore.Persistence)
			owner, p, err := store.StartResume("job")
			require.NoError(t, err)
			planBefore, err := json.Marshal(p.Secondary)
			require.NoError(t, err)
			progress := owner.SecondaryProgress()
			require.NotNil(t, progress)
			collProgress := progress.Collections[123]
			require.NotNil(t, collProgress)
			op := &collProgress.SnapshotImport
			if tc.format == meta.FormatBinlog {
				require.Equal(t, "restore-temp-job-default-test_coll/", collProgress.StagingDir)
				require.Len(t, collProgress.BinlogImports[0], 1)
				op = &collProgress.BinlogImports[0][0]
				input := p.Secondary.Collections[123].Phases[0][0]
				relative, err := filepath.Rel(root, input.Batch.Dirs[0].Insert)
				require.NoError(t, err)
				mu.Lock()
				staged = filepath.Join(c.Milvus.Storage.RootPath.Val, collProgress.StagingDir, relative, "log")
				mu.Unlock()
				require.FileExists(t, staged)
				// Keep the same key and size to detect an incorrect size-only shortcut.
				require.NoError(t, os.WriteFile(staged, []byte("broken"), 0o600))
			}
			if tc.second == nil {
				require.Contains(t, result.ErrorMessage, "injected final verification failure")
				require.Equal(t, jobstate.SecondaryImportCompleted, op.State)
			}
			id := op.JobID
			require.NotZero(t, id)
			assert.True(t, progress.StreamCheckpoint.Sent(importKey(id)))
			Resume(ctx, "job", owner, p)
			result = owner.Snapshot()
			if tc.success {
				require.Equal(t, jobstate.RestoreStateSuccess, result.State, result.ErrorMessage)
				assert.Nil(t, owner.SecondaryProgress())
				assert.Equal(t, jobstate.SecondaryImportCompleted, op.State)
				srv.mu.Lock()
				assert.True(t, proto.Equal(flush, srv.lastMessage))
				if tc.second == nil {
					count := 0
					for _, tick := range srv.ticks {
						if tick == 100 {
							count++
						}
					}
					assert.Equal(t, 1, count)
				}
				srv.mu.Unlock()
			} else {
				assert.Equal(t, jobstate.RestoreStateFail, result.State)
				assert.Same(t, progress, owner.SecondaryProgress())
				assert.NotEqual(t, jobstate.SecondaryImportCompleted, op.State)
			}
			if staged != "" {
				if !tc.success {
					assert.FileExists(t, staged)
					cleaner, stored, err := store.StartCleanup("job")
					require.NoError(t, err)
					err = CleanupFailed(ctx, cleaner, stored)
					cleaner.FinishCleanup(err)
					require.NoError(t, err)
				}
				assert.NoFileExists(t, staged)
				assert.Empty(t, collProgress.StagingDir)
			}
			if tc.replace {
				assert.NotEqual(t, id, op.JobID)
			} else {
				assert.Equal(t, id, op.JobID)
			}
			planAfter, err := json.Marshal(p.Secondary)
			require.NoError(t, err)
			assert.JSONEq(t, string(planBefore), string(planAfter))
			mu.Lock()
			defer mu.Unlock()
			assert.Empty(t, states)
			require.NotEmpty(t, queried)
			assert.Equal(t, strconv.FormatInt(op.JobID, 10), queried[len(queried)-1])
		})
	}
}

func TestBulkInsertJobResume(t *testing.T) {
	for _, tc := range []struct {
		name             string
		first, second    []string
		replace, success bool
	}{
		{"MismatchedID", []string{"query-error"}, []string{"wrong-job"}, false, false},
		{"RecordedFailureNowCompleted", []string{"Failed"}, []string{"Completed"}, false, true},
		{"LostPoll", []string{"query-error"}, []string{"Completed"}, false, true},
		{"GCReportedAsFailed", []string{"query-error"}, []string{"missing-in-reason", "Completed"}, false, true},
		{"JobNotYetVisible", []string{"query-error"}, []string{"not-found", "not-found", "Completed"}, false, true},
		{"PendingThenFailed", []string{"query-error"}, []string{"Pending", "Importing", "Failed"}, false, false},
		{"UncommittedThenFailed", []string{"query-error"}, []string{"Uncommitted", "Failed"}, false, false},
		{"CommittingThenFailed", []string{"query-error"}, []string{"Committing", "Failed"}, false, false},
		{"ReplacementFailsAgain", []string{"query-error"}, []string{"Failed", "Failed"}, true, false},
		{"LostCommitResponse", []string{"Uncommitted", "query-error"}, []string{"Completed"}, false, true},
		{"AdoptedFailure", []string{"query-error"}, []string{"Failed", "Uncommitted", "Completed"}, true, true},
		{"ObservedCommitting", []string{"Committing", "query-error"}, []string{"Failed", "Uncommitted", "Completed"}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vchannels := newTestVChannels()
				stream := &recordingStream{}
				states := append(append([]string(nil), tc.first...), tc.second...)
				wantCommits := 0
				for _, s := range states {
					if s == string(milvus.ImportStateUncommitted) {
						wantCommits++
					}
				}

				var queried []string
				restful := &fakeRestful{onCall: func(jobID string) (*milvus.GetProcessResp, error) {
					queried = append(queried, jobID)
					if len(states) == 0 {
						assert.Fail(t, "unexpected job query")
						return nil, errors.New("unexpected job query")
					}
					state := states[0]
					states = states[1:]
					switch state {
					case "wrong-job":
						resp := &milvus.GetProcessResp{}
						resp.Data.JobId = "other"
						resp.Data.State = string(milvus.ImportStateFailed)
						return resp, nil
					case "query-error":
						return nil, errors.New("injected invalid query response")
					case "not-found":
						return &milvus.GetProcessResp{
							Code:    2100,
							Message: fmt.Sprintf("import job does not exist, jobID=%s", jobID),
						}, nil
					case "missing-in-reason":
						resp := &milvus.GetProcessResp{}
						resp.Data.State = string(milvus.ImportStateFailed)
						resp.Data.Reason = fmt.Sprintf("import job does not exist, jobID=%s", jobID)
						return resp, nil
					default:
						resp := &milvus.GetProcessResp{}
						resp.Data.State = state
						return resp, nil
					}
				}}

				sentOps := make(map[string]bool)
				var submitted []int64
				job := bulkInsertJob{
					dbName:       "default",
					collectionID: 123,
					vchannels:    vchannels,
					streamCli:    stream,
					restfulCli:   restful,
					logger:       zap.NewNop(),
					submit: func(_ context.Context, id int64) error {
						submitted = append(submitted, id)
						sentOps[importKey(id)] = true
						return nil
					},
				}

				runOnce := func(op *jobstate.SecondaryImportProgress) error {
					checkpoint, err := milvus.RestoreStreamCheckpoint(&milvus.StreamCheckpointSnapshot{
						Operations: sentOps,
					})
					require.NoError(t, err)
					job.streamCheckpoint = checkpoint

					state, err := job.start(context.Background(), op)
					if err != nil {
						return err
					}
					return job.wait(context.Background(), op, state)
				}

				op := &jobstate.SecondaryImportProgress{}
				require.Error(t, runOnce(op))
				firstID := op.JobID
				require.NotZero(t, firstID)
				assert.True(t, sentOps[importKey(firstID)])

				err := runOnce(op)
				if tc.success {
					require.NoError(t, err)
					assert.Equal(t, jobstate.SecondaryImportCompleted, op.State)
				} else {
					require.Error(t, err)
					assert.NotEqual(t, jobstate.SecondaryImportCompleted, op.State)
				}
				if tc.replace {
					assert.NotEqual(t, firstID, op.JobID)
					assert.Equal(t, []int64{firstID, op.JobID}, submitted)
				} else {
					assert.Equal(t, firstID, op.JobID)
					assert.Equal(t, []int64{firstID}, submitted)
				}
				assert.Empty(t, states)
				require.NotEmpty(t, queried)
				assert.Equal(t, strconv.FormatInt(op.JobID, 10), queried[len(queried)-1])
				assert.Len(t, stream.messagesByType(strconv.Itoa(_commitImportMessageType)), wantCommits*len(vchannels))
			})
		})
	}
}

func TestSiblingFailureKeepsSubmittedImport(t *testing.T) {
	for _, phase := range []string{"Wait", "Start"} {
		t.Run(phase, func(t *testing.T) {
			bQuery := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req milvus.GetProgressReq
				if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
					return
				}
				if req.JobId == "42" {
					close(bQuery)
					<-r.Context().Done()
					return
				}
				assert.Equal(t, "41", req.JobId)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"code":0,"data":{"jobId":"41","state":"Failed","reason":"access denied"}}`)
			}))
			defer server.Close()
			conf := cfg.New()
			conf.Milvus.Rest.Endpoint.Val = server.URL
			cli, err := milvus.NewRestful(&conf.Milvus)
			require.NoError(t, err)
			checkpoint, err := milvus.RestoreStreamCheckpoint(&milvus.StreamCheckpointSnapshot{
				Operations: map[string]bool{importKey(42): true},
			})
			require.NoError(t, err)
			job := bulkInsertJob{restfulCli: cli, streamCheckpoint: checkpoint, logger: zap.NewNop(),
				submit: func(context.Context, int64) error {
					return fmt.Errorf("unexpected replacement submission")
				},
			}
			a := jobstate.SecondaryImportProgress{JobID: 41}
			b := jobstate.SecondaryImportProgress{JobID: 42}
			timeout, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			group, ctx := errgroup.WithContext(timeout)
			group.Go(func() error {
				select {
				case <-bQuery:
					return job.wait(ctx, &a, "")
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			var bErr error
			group.Go(func() error {
				if phase == "Start" {
					_, bErr = job.start(ctx, &b)
				} else {
					bErr = job.wait(ctx, &b, "")
				}
				return bErr
			})
			require.ErrorIs(t, group.Wait(), milvus.ErrRemoteJobFailed)
			assert.ErrorIs(t, bErr, milvus.ErrRemoteJobFailed)
			assert.Equal(t, jobstate.SecondaryImportFailed, a.State)
			job.restfulCli = &fakeRestful{}
			state, err := job.start(timeout, &b)
			require.NoError(t, err)
			require.Equal(t, milvus.ImportStateCompleted, state)
			assert.Equal(t, int64(42), b.JobID)
		})
	}
}

func TestResumeReplacementInterruptedBeforeSubmission(t *testing.T) {
	store := jobstate.NewStore()
	tracker, addErr := store.AddRestoreTask("job", true)
	require.NoError(t, addErr)
	plan := &restoreplan.Plan{Secondary: &restoreplan.Secondary{
		Collections: map[int64]*restoreplan.SecondaryCollection{123: {}},
	}}
	progress := jobstate.NewSecondaryProgress(plan.Secondary)
	checkpoint, err := milvus.RestoreStreamCheckpoint(&milvus.StreamCheckpointSnapshot{
		Operations: map[string]bool{importKey(41): true},
	})
	require.NoError(t, err)
	progress.StreamCheckpoint = checkpoint
	progress.Collections[123].SnapshotImport = jobstate.SecondaryImportProgress{
		JobID: 41, State: jobstate.SecondaryImportFailed,
	}
	tracker.SaveSecondaryPlan(plan, progress)
	tracker.SetFail(assert.AnError)

	var submitted []int64
	for _, submitErr := range []error{assert.AnError, context.Canceled, nil} {
		owner, _, err := store.StartResume("job")
		require.NoError(t, err)
		saved := owner.SecondaryProgress()
		op := &saved.Collections[123].SnapshotImport
		// Only the original failed ID needs confirmation; the pending replacement
		// has not yet been registered and must go straight to submit.
		job := bulkInsertJob{
			streamCheckpoint: saved.StreamCheckpoint,
			logger:           zap.NewNop(),
			submit: func(_ context.Context, id int64) error {
				submitted = append(submitted, id)
				assert.Equal(t, id, op.JobID)
				assert.Equal(t, jobstate.SecondaryImportPending, op.State)
				return submitErr // Fail before the message is registered/sent.
			},
		}
		if op.JobID == 41 {
			job.restfulCli = &fakeRestful{states: []milvus.ImportState{milvus.ImportStateFailed}}
		}
		state, err := job.start(t.Context(), op)
		assert.NotZero(t, op.JobID)
		assert.NotEqual(t, int64(41), op.JobID)
		require.NotEmpty(t, submitted)
		assert.Equal(t, submitted[0], op.JobID)
		assert.False(t, saved.StreamCheckpoint.Sent(importKey(op.JobID)))
		if submitErr != nil {
			require.ErrorIs(t, err, submitErr)
			owner.SetFail(err)
			assert.Equal(t, jobstate.SecondaryImportPending, op.State)
			continue
		}
		require.NoError(t, err)
		job.restfulCli = &fakeRestful{}
		require.NoError(t, job.wait(t.Context(), op, state))
		assert.Equal(t, jobstate.SecondaryImportCompleted, op.State)
		owner.SetSuccess()
	}
	assert.Len(t, submitted, 3)
	assert.Equal(t, jobstate.RestoreStateSuccess, tracker.Snapshot().State)
}

func TestResumeCompletedCollectionWithoutDatabaseMetadata(t *testing.T) {
	tracker, addErr := jobstate.NewStore().AddRestoreTask("job", true)
	require.NoError(t, addErr)
	coll := &backuppb.CollectionBackupInfo{DbName: "sales", CollectionName: "orders"}
	target := collref.New(coll.GetDbName(), coll.GetCollectionName())
	tracker.NewCollTracker(target, 1).NewJob(1).SetCompleted()

	task := &Task{tracker: tracker}
	assert.NoError(t, task.runCollTask(t.Context(), nil, coll, ddlTaskArgs{}, nil, loadTaskArgs{}))
}

func TestResumeMatchesBinlogProgressToPlannedBatches(t *testing.T) {
	vchannels := newTestVChannels()[:1]
	coll := newTestCollBackup(vchannels, nil, nil)
	id := coll.GetCollectionId()
	delta := func(dir string) batch {
		return batch{isL0: true, partitionDirs: []partitionDir{{deltaLogDir: dir}}}
	}
	plan := &restoreplan.SecondaryCollection{}
	plan.Phases[0] = planImports(10, []batch{{partitionDirs: []partitionDir{{insertLogDir: "/insert"}}}})
	plan.Phases[1] = planImports(10, []batch{delta("/first"), delta("/second")})
	plan.Phases[2] = planImports(common.AllPartitionsID, []batch{delta("/global")})

	store := jobstate.NewStore()
	tracker, addErr := store.AddRestoreTask("job", true)
	require.NoError(t, addErr)
	fullPlan := &restoreplan.Plan{Secondary: &restoreplan.Secondary{
		Collections: map[int64]*restoreplan.SecondaryCollection{id: plan},
	}}
	progress := jobstate.NewSecondaryProgress(fullPlan.Secondary)
	progress.StreamCheckpoint = milvus.NewStreamCheckpoint(newTestPchTS(vchannels))
	tracker.SaveSecondaryPlan(fullPlan, progress)
	batches := progress.Collections[id].BinlogImports
	batches[0][0] = jobstate.SecondaryImportProgress{JobID: 11, State: jobstate.SecondaryImportCompleted}
	batches[1][0] = jobstate.SecondaryImportProgress{JobID: 21, State: jobstate.SecondaryImportCompleted}
	batches[1][1].JobID = 22 // Allocated before the interrupted submission.
	tracker.SetFail(assert.AnError)

	owner, saved, err := store.StartResume("job")
	require.NoError(t, err)
	stream := &recordingStream{}
	task := newTestBinlogDMLTask(t, coll, stream)
	resumed := owner.SecondaryProgress()
	task.saved = saved.Secondary.Collections[id]
	task.progress = resumed.Collections[id]
	task.enableResume = owner.ResumeEnabled()
	task.streamCheckpoint = resumed.StreamCheckpoint
	require.NoError(t, task.Execute(t.Context()))

	bodies := importBodies(t, stream)
	require.Len(t, bodies, 2)
	globalID := batches[2][0].JobID
	assert.NotZero(t, globalID)
	for i, want := range []struct {
		id, partition int64
		path          string
	}{{22, 10, "/second"}, {globalID, common.AllPartitionsID, "/global"}} {
		body := bodies[i]
		assert.Equal(t, want.id, body.GetJobID())
		assert.Equal(t, []int64{want.partition}, body.GetPartitionIDs())
		require.Len(t, body.GetFiles(), 1)
		assert.Equal(t, []string{want.path}, body.GetFiles()[0].GetPaths())
	}
	assert.Equal(t, jobstate.SecondaryImportCompleted, batches[1][1].State)
	assert.Equal(t, jobstate.SecondaryImportCompleted, batches[2][0].State)
}

func TestResubmissionRecopiesBinlogsIntoSavedDirectory(t *testing.T) {
	ctx := t.Context()
	client, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	copier, err := storage.NewCopier(client, client, storage.CopierOpt{Concurrency: 1})
	require.NoError(t, err)
	const stagingDir = "restore-temp-test/"
	task := &collBinlogDMLTask{
		backupStorage: client, milvusStorage: client, backupDir: t.TempDir(), milvusRootPath: t.TempDir(),
		copier: copier, logger: zap.NewNop(),
	}
	source := filepath.Join(task.backupDir, "binlogs")
	dest := filepath.Join(task.milvusRootPath, stagingDir, "binlogs")
	require.NoError(t, os.MkdirAll(source, 0o755))
	require.NoError(t, os.MkdirAll(dest, 0o755))
	for _, name := range []string{"a", "b"} {
		require.NoError(t, os.WriteFile(filepath.Join(source, name), []byte("complete"), 0o600))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dest, "a"), []byte("outdated"), 0o600))
	input := batch{partitionDirs: []partitionDir{{insertLogDir: source + "/"}}}
	staged, err := task.stageBatch(ctx, input, stagingDir)
	require.NoError(t, err)
	assert.Equal(t, "restore-temp-test/binlogs/", staged.partitionDirs[0].insertLogDir)
	for _, name := range []string{"a", "b"} {
		data, err := os.ReadFile(filepath.Join(dest, name))
		require.NoError(t, err)
		assert.Equal(t, "complete", string(data))
	}
}

func TestSecondaryPartialCopyCleanup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		enableResume bool
		wantFile     bool
	}{
		{"DefaultCleansPartialCopy", false, false},
		{"ResumableRetainsPartialCopy", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			local, err := storage.NewClient(ctx, storage.Config{Provider: cfg.ProviderLocal})
			require.NoError(t, err)
			copier, err := storage.NewCopier(local, local, storage.CopierOpt{Concurrency: 1})
			require.NoError(t, err)
			root := t.TempDir()
			insert := filepath.Join(root, "insert")
			require.NoError(t, os.MkdirAll(insert, 0o755))
			file := filepath.Join(insert, "log")
			require.NoError(t, os.WriteFile(file, []byte("data"), 0o600))

			// Listing delta fails after the insert log has been copied.
			plan := &restoreplan.SecondaryCollection{StageBinlogs: true}
			plan.Phases[0] = []restoreplan.SecondaryImport{{Batch: restoreplan.BinlogImportBatch{
				Dirs: []restoreplan.Directory{{Insert: insert + "/", Delta: filepath.Join(file, "delta") + "/"}},
			}}}
			task := &collBinlogDMLTask{
				enableResume: tc.enableResume,
				taskID:       "job",
				collBackup:   &backuppb.CollectionBackupInfo{DbName: "db", CollectionName: "coll"},
				saved:        plan, progress: jobstate.NewSecondaryCollectionProgress(plan),
				backupDir: root, backupStorage: local, milvusStorage: local, milvusRootPath: t.TempDir(),
				copier: copier, logger: zap.NewNop(),
			}
			if tc.enableResume {
				task.streamCheckpoint = milvus.NewStreamCheckpoint(nil)
			}
			staged := filepath.Join(task.milvusRootPath, "restore-temp-job-db-coll", "insert", "log")
			require.ErrorContains(t, task.Execute(ctx), "stage delta log dir")
			if tc.wantFile {
				assert.FileExists(t, staged)
			} else {
				assert.NoFileExists(t, staged)
			}
		})
	}
}

func TestSecondaryRequiresPreparedProgress(t *testing.T) {
	tracker, err := jobstate.NewStore().AddRestoreTask("job", true)
	require.NoError(t, err)
	plan := &restoreplan.Secondary{Collections: map[int64]*restoreplan.SecondaryCollection{42: {}}}
	task := &Task{
		args: TaskArgs{TaskID: "job", Backup: &backuppb.BackupInfo{CollectionBackups: []*backuppb.CollectionBackupInfo{{CollectionId: 42}}}},
		plan: plan, tracker: tracker,
	}
	assert.ErrorContains(t, task.validatePreparedProgress(), "missing restore progress")
	task.progress = jobstate.NewSecondaryProgress(plan)
	assert.ErrorContains(t, task.validatePreparedProgress(), "missing stream checkpoint")
	task.progress.StreamCheckpoint = milvus.NewStreamCheckpoint(nil)
	require.NoError(t, task.validatePreparedProgress())
	delete(task.progress.Collections, 42)
	assert.ErrorContains(t, task.validatePreparedProgress(), "collection 42")
}

func TestSecondaryLocalStagingKey(t *testing.T) {
	local, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)
	task := &collBinlogDMLTask{milvusStorage: local}
	assert.Equal(t, "/stage/binlogs/", task.destKey("stage/binlogs/"))
	assert.Empty(t, task.destKey(""))
	task.milvusRootPath = "/mnt/milvus/"
	assert.Equal(t, "/mnt/milvus/stage/binlogs/", task.destKey("stage/binlogs/"))
}

func TestResumedTaskConstructsSingleJobWideCopier(t *testing.T) {
	flush := message.NewFlushAllMessageBuilderV2().WithHeader(&message.FlushAllMessageHeader{}).WithBody(&message.FlushAllMessageBody{}).
		WithBroadcast([]string{resumePch + "_vcchan"}).MustBuildBroadcast().WithBroadcastID(77).SplitIntoMutableMessage()[0].
		WithTimeTick(100).WithLastConfirmed(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessage(milvus.NewFakeMessageID(100, message.WALNameKafka)).IntoImmutableMessageProto()
	raw, err := proto.Marshal(flush)
	require.NoError(t, err)

	local, err := storage.NewClient(t.Context(), storage.Config{Provider: cfg.ProviderLocal})
	require.NoError(t, err)

	vch := resumePch + "_123v0"
	collA := newTestCollBackup([]string{vch}, nil, nil)
	collB := newTestCollBackup([]string{vch}, nil, nil)
	collB.CollectionId, collB.CollectionName = 124, "test_coll_2"

	// Resumed task honors StageBinlogs persisted in the plan even under same-backend auto mode.
	task := &Task{
		plan: &restoreplan.Secondary{
			Collections: map[int64]*restoreplan.SecondaryCollection{
				123: {StageBinlogs: true},
				124: {StageBinlogs: true},
			},
		},
		args: TaskArgs{
			TaskID: "resumed-job", EnableResume: true, Params: cfg.New(),
			BackupDir: t.TempDir(), BackupStorage: local, MilvusStorage: local,
			Backup: &backuppb.BackupInfo{
				Format:               meta.FormatBinlog,
				PhysicalChannelNames: []string{resumePch},
				FlushAllMsgsBase64:   map[string]string{resumePch: base64.StdEncoding.EncodeToString(raw)},
				CollectionBackups:    []*backuppb.CollectionBackupInfo{collA, collB},
			},
		},
		logger: zap.NewNop(),
	}

	factory, err := task.newCollDMLTaskFactory()
	require.NoError(t, err)
	require.NotNil(t, task.copier)

	dmlA, err := factory(collA)
	require.NoError(t, err)
	dmlB, err := factory(collB)
	require.NoError(t, err)
	assert.Same(t, task.copier, dmlA.(*collBinlogDMLTask).copier)
	assert.Same(t, task.copier, dmlB.(*collBinlogDMLTask).copier)
}
