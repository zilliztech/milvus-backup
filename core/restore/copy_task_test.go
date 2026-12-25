package restore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

func TestDestKey(t *testing.T) {
	// a non-local target keeps the key as-is, whatever the root path says
	minio := newTestStorageClient(t, cfg.ProviderMinio)
	assert.Equal(t, "restore-temp-1/", destKey(minio, "/data", "restore-temp-1/"))

	// a local target resolves against the directory milvus-backup writes to,
	// keeping the key's trailing slash for the prefix replacement on copy
	local := newTestStorageClient(t, cfg.ProviderLocal)
	assert.Equal(t, "/data/restore-temp-1/", destKey(local, "/data", "restore-temp-1/"))
	assert.Equal(t, "/data/insert", destKey(local, "/data", "insert"))

	assert.Equal(t, "", destKey(local, "/data", ""))
}

type stubCopier struct {
	copyPrefix func(ctx context.Context, srcPrefix, destPrefix string, opts ...storage.CopyOpt) error
}

func (s *stubCopier) CopyObjects(context.Context, []storage.CopyAttr, ...storage.CopyOpt) error {
	return errors.New("unexpected CopyObjects call")
}

func (s *stubCopier) CopyPrefix(ctx context.Context, srcPrefix, destPrefix string, opts ...storage.CopyOpt) error {
	return s.copyPrefix(ctx, srcPrefix, destPrefix, opts...)
}

func TestCopyTaskExecute(t *testing.T) {
	t.Run("CopiesAndVerifiesInsertAndDeltaDirs", func(t *testing.T) {
		backupRoot, milvusRoot := t.TempDir(), t.TempDir()
		insertSrc := filepath.Join(backupRoot, "binlogs/insert_log/1/2/3") + "/"
		deltaSrc := filepath.Join(backupRoot, "binlogs/delta_log/1/2/3") + "/"
		require.NoError(t, os.MkdirAll(filepath.Join(insertSrc, "100"), 0o755))
		require.NoError(t, os.MkdirAll(deltaSrc, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(insertSrc, "100", "log1"), []byte("insert-bytes"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(deltaSrc, "del1"), []byte("delta-bytes"), 0o644))

		srcCli := newTestStorageClient(t, cfg.ProviderLocal)
		destCli := newTestStorageClient(t, cfg.ProviderLocal)
		copier, err := storage.NewCopier(srcCli, destCli, storage.CopierOpt{
			Mode:        storage.CopyModeStreaming,
			Concurrency: 2,
		})
		require.NoError(t, err)

		c := newCopyTask(importTaskArgs{
			taskID:         "job1",
			target:         collref.New("db1", "coll1"),
			staging:        true,
			backupDir:      backupRoot + "/",
			backupStorage:  srcCli,
			milvusStorage:  destCli,
			milvusRootPath: milvusRoot,
			copier:         copier,
			logger:         zap.NewNop(),
		})
		require.NotNil(t, c)

		got, err := c.Execute(t.Context(), []partitionDir{{
			insertLogDir: insertSrc,
			deltaLogDir:  deltaSrc,
			size:         23,
		}})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, c.tempDir+"binlogs/insert_log/1/2/3/", got[0].insertLogDir)
		assert.Equal(t, c.tempDir+"binlogs/delta_log/1/2/3/", got[0].deltaLogDir)
		assert.EqualValues(t, 23, got[0].size)

		stagedInsert, err := os.ReadFile(filepath.Join(milvusRoot, got[0].insertLogDir, "100", "log1"))
		require.NoError(t, err)
		assert.Equal(t, "insert-bytes", string(stagedInsert))
		stagedDelta, err := os.ReadFile(filepath.Join(milvusRoot, got[0].deltaLogDir, "del1"))
		require.NoError(t, err)
		assert.Equal(t, "delta-bytes", string(stagedDelta))

		c.Cleanup(t.Context())
		assert.NoDirExists(t, filepath.Join(milvusRoot, c.tempDir))
	})

	t.Run("NilTaskAndDisabledStaging", func(t *testing.T) {
		c := newCopyTask(importTaskArgs{staging: false})
		require.Nil(t, c)

		dirs := []partitionDir{{insertLogDir: "backup/insert/", deltaLogDir: "backup/delta/", size: 12}}
		got, err := c.Execute(t.Context(), dirs)
		require.NoError(t, err)
		assert.Equal(t, dirs, got)
		c.Cleanup(t.Context())
	})

	t.Run("PropagatesCopyAndVerifyFailures", func(t *testing.T) {
		backupRoot, milvusRoot := t.TempDir(), t.TempDir()
		insertSrc := filepath.Join(backupRoot, "binlogs/insert") + "/"
		require.NoError(t, os.MkdirAll(insertSrc, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(insertSrc, "log1"), []byte("12345"), 0o644))

		srcCli := newTestStorageClient(t, cfg.ProviderLocal)
		destCli := newTestStorageClient(t, cfg.ProviderLocal)
		newTask := func(cp storage.Copier) *copyTask {
			return newCopyTask(importTaskArgs{
				taskID:         "job1",
				target:         collref.New("db", "coll"),
				staging:        true,
				backupDir:      backupRoot + "/",
				backupStorage:  srcCli,
				milvusStorage:  destCli,
				milvusRootPath: milvusRoot,
				copier:         cp,
				logger:         zap.NewNop(),
			})
		}

		_, err := newTask(nil).Execute(t.Context(), []partitionDir{{insertLogDir: insertSrc}})
		require.ErrorContains(t, err, "restore: storage copier is nil")

		failCopier := &stubCopier{copyPrefix: func(context.Context, string, string, ...storage.CopyOpt) error {
			return assert.AnError
		}}
		_, err = newTask(failCopier).Execute(t.Context(), []partitionDir{{deltaLogDir: insertSrc}})
		require.ErrorIs(t, err, assert.AnError)
		assert.ErrorContains(t, err, "restore: copy delta log dir")

		noopCopier := &stubCopier{copyPrefix: func(context.Context, string, string, ...storage.CopyOpt) error {
			return nil
		}}
		_, err = newTask(noopCopier).Execute(t.Context(), []partitionDir{{insertLogDir: insertSrc}})
		assert.ErrorContains(t, err, "restore: verify temporary restore file")
	})
}
