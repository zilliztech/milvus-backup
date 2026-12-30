package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
	"github.com/zilliztech/milvus-backup/internal/task"
)

func testMigrateParams(concurrency int) *cfg.Config {
	var params cfg.Config
	params.Backup.Storage.RootPath.Val = "root"
	params.Transfer.Concurrency.Val = concurrency
	return &params
}

func TestStartMigrate(t *testing.T) {
	t.Run("RefusesWhenMetaUnreadable", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/full_meta.json", false).
			Return(errorSeq(errors.New("stat denied")))

		mgr := task.NewManager()
		_, err := startMigrate(context.Background(), mgr, cli, testMigrateParams(2),
			MigrateRequest{TaskID: "task-1", BackupName: "backup1", ClusterID: "cluster-1"})

		assert.ErrorContains(t, err, "stat denied")
		_, err = mgr.Snapshot("task-1")
		assert.ErrorIs(t, err, task.ErrNotFound)
	})

	t.Run("RefusesDuplicateNameInFlight", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{}).Maybe()
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		mgr := task.NewManager()
		gate := make(chan struct{})
		defer close(gate)

		existingTree, err := task.NewTree(task.LeafFunc("backup1", func(context.Context) error {
			<-gate
			return nil
		}))
		require.NoError(t, err)
		require.NoError(t, mgr.Submit("task-0", existingTree, task.WithExclusiveKey("backup:backup1")))

		_, err = startMigrate(context.Background(), mgr, cli, testMigrateParams(2),
			MigrateRequest{TaskID: "task-1", BackupName: "backup1", ClusterID: "cluster-1"})
		assert.ErrorIs(t, err, task.ErrConflict)
		assert.ErrorContains(t, err, "backup1")
	})

	t.Run("SubmitsTreeAndSettlesFailureInManager", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{}).Maybe()
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		var mu sync.Mutex
		var gotCluster, gotPath string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				ClusterID string `json:"clusterId"`
				Path      string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			gotCluster = body.ClusterID
			gotPath = body.Path
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code": 1, "message": "volume quota exceeded"}`))
		}))
		t.Cleanup(srv.Close)

		params := testMigrateParams(2)
		params.Cloud.Endpoint.Val = srv.URL
		params.Cloud.APIKey.Val = "api-key"

		mgr := task.NewManager()
		cloudJobID, err := startMigrate(context.Background(), mgr, cli, params,
			MigrateRequest{TaskID: "task-1", BackupName: "backup1", ClusterID: "cluster-1"})
		require.NoError(t, err)

		snap, err := mgr.Wait(context.Background(), "task-1")
		require.NoError(t, err)
		assert.Equal(t, task.StateFailed, snap.State)
		assert.ErrorContains(t, snap.Error, "volume quota exceeded")
		mu.Lock()
		assert.Equal(t, "cluster-1", gotCluster)
		assert.Equal(t, "task-1", gotPath)
		mu.Unlock()

		_, err = cloudJobID.Get()
		assert.ErrorIs(t, err, task.ErrSlotUnset)
	})
}

func TestPlanMigrate(t *testing.T) {
	t.Run("BuildsTreeWithoutCallingCloud", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().Config().Return(storage.Config{
			Provider: cfg.ProviderS3,
			Bucket:   "backup-bucket",
		}).Once()
		expectFullMeta(t, cli, "root/backup1",
			&backuppb.BackupInfo{Id: "a", Name: "backup1"})

		var cloudHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			cloudHits.Add(1)
			http.Error(w, "unexpected cloud call", http.StatusInternalServerError)
		}))
		t.Cleanup(srv.Close)

		params := testMigrateParams(4)
		params.Cloud.Endpoint.Val = srv.URL

		tree, _, err := planMigrate(context.Background(), cli, params,
			MigrateRequest{BackupName: "backup1", ClusterID: "in01-abc"})
		require.NoError(t, err)
		assert.Zero(t, cloudHits.Load())

		snap := tree.Snapshot()
		assert.Equal(t, "migrate", snap.Name)
		assert.Equal(t, task.KindSerial, snap.Kind)
		assert.Equal(t, "backup=backup1, cluster=in01-abc", snap.Desc)
		assert.Equal(t, task.StatePending, snap.State)
		require.Len(t, snap.Children, 4)
		assert.Equal(t, task.RoleSetup, snap.Children[0].Role)
		assert.Empty(t, snap.Children[0].Desc)
		assert.Equal(t, task.RoleWork, snap.Children[1].Role)
		assert.Equal(t, "src=s3://backup-bucket/root/backup1/, mode=streaming, concurrency=4", snap.Children[1].Desc)
		assert.Equal(t, "verify", snap.Children[2].Name)
		assert.Equal(t, task.RoleWork, snap.Children[2].Role)
		assert.Empty(t, snap.Children[2].Desc)
		assert.Equal(t, task.RoleWork, snap.Children[3].Role)
		assert.Empty(t, snap.Children[3].Desc)
	})

	t.Run("RefusesWhenMetaUnreadable", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/full_meta.json", false).
			Return(errorSeq(errors.New("stat denied")))

		tree, _, err := planMigrate(context.Background(), cli, testMigrateParams(4),
			MigrateRequest{BackupName: "backup1", ClusterID: "in01-abc"})
		assert.Nil(t, tree)
		assert.ErrorContains(t, err, "stat denied")
	})
}
