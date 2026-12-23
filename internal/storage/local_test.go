package storage

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalClient_CRUD(t *testing.T) {
	dir := t.TempDir()
	cli := &localClient{}
	ctx := context.Background()

	key := filepath.Join(dir, "src", "test.txt")
	payload := []byte("hello")

	// Upload creates parent directories and writes the payload.
	require.NoError(t, cli.UploadObject(ctx, UploadObjectInput{
		Key:  key,
		Body: bytes.NewReader(payload),
		Size: int64(len(payload)),
	}))
	assert.FileExists(t, key)

	// Head reports key and file size.
	attr, err := cli.HeadObject(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, key, attr.Key)
	assert.Equal(t, int64(len(payload)), attr.Length)

	// Get streams back the uploaded bytes.
	obj, err := cli.GetObject(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, int64(len(payload)), obj.Length)
	content, err := io.ReadAll(obj.Body)
	require.NoError(t, obj.Body.Close())
	require.NoError(t, err)
	assert.Equal(t, payload, content)

	// Copy creates destination parent directories and copies content.
	destKey := filepath.Join(dir, "backup", "test.txt")
	assert.NoFileExists(t, destKey)
	require.NoError(t, cli.CopyObject(ctx, CopyObjectInput{
		SrcCli:  cli,
		SrcAttr: ObjectAttr{Key: key, Length: int64(len(payload))},
		DestKey: destKey,
	}))
	copied, err := os.ReadFile(destKey)
	require.NoError(t, err)
	assert.Equal(t, payload, copied)

	// Delete removes the file.
	require.NoError(t, cli.DeleteObject(ctx, key))
	assert.NoFileExists(t, key)
}

func TestLocalClient_ObjectNotFound(t *testing.T) {
	ctx := context.Background()
	cli := &localClient{}

	t.Run("MissingKeyWrapsErrObjectNotFound", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "absent", "file.bin")

		_, err := cli.HeadObject(ctx, missing)
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.ErrorIs(t, err, fs.ErrNotExist)

		_, err = cli.GetObject(ctx, missing)
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.ErrorIs(t, err, fs.ErrNotExist)

		err = cli.DeleteObject(ctx, missing)
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.ErrorIs(t, err, fs.ErrNotExist)
	})

	t.Run("NonMissingErrorIsNotErrObjectNotFound", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file.bin")
		require.NoError(t, os.WriteFile(file, []byte("x"), 0o644))
		underFile := filepath.Join(file, "nested")

		_, err := cli.HeadObject(ctx, underFile)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotFound)

		_, err = cli.GetObject(ctx, underFile)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotFound)

		err = cli.DeleteObject(ctx, underFile)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrObjectNotFound)
	})
}

func TestLocalClient_NewObjectIter(t *testing.T) {
	dir := t.TempDir()

	keys := []string{
		filepath.Join(dir, "backup", "meta", "test.txt"),
		filepath.Join(dir, "backup", "meta", "test2.txt"),
		filepath.Join(dir, "backup", "meta", "test3.txt"),
		filepath.Join(dir, "backup", "binlogs", "test.txt"),
		filepath.Join(dir, "backup", "binlogs", "test2.txt"),
		filepath.Join(dir, "backup", "binlogs", "test3.txt"),
	}

	for _, key := range keys {
		require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o755))
		require.NoError(t, os.WriteFile(key, []byte{0}, 0o644))
	}

	t.Run("PrefixIsFile", func(t *testing.T) {
		cli := &localClient{}
		file := filepath.Join(dir, "backup", "meta", "test.txt")

		for _, recursive := range []bool{false, true} {
			var entries []ObjectAttr
			for entry, err := range cli.NewObjectIter(context.Background(), file, recursive) {
				require.NoError(t, err)
				entries = append(entries, entry)
			}
			assert.Equal(t, []ObjectAttr{{Key: file, Length: 1}}, entries)
		}
	})

	t.Run("Empty", func(t *testing.T) {
		cli := &localClient{}

		for _, recursive := range []bool{false, true} {
			var count int
			for _, err := range cli.NewObjectIter(context.Background(), filepath.Join(dir, "not_exist"), recursive) {
				require.NoError(t, err)
				count++
			}
			assert.Equal(t, 0, count)
		}
	})

	t.Run("StatErrorSurfacesThroughFirstIteration", func(t *testing.T) {
		// The sequence is lazy: a prefix whose path crosses a regular file
		// (ENOTDIR) must surface the stat error on the first iteration.
		cli := &localClient{}
		for _, err := range cli.NewObjectIter(context.Background(), filepath.Join(dir, "backup", "meta", "test.txt", "nested"), true) {
			assert.Error(t, err)
			return
		}
		assert.Fail(t, "expected a stat error from the first iteration")
	})

	t.Run("Recursive", func(t *testing.T) {
		cli := &localClient{}

		var entries []ObjectAttr
		for entry, err := range cli.NewObjectIter(context.Background(), filepath.Join(dir, "backup"), true) {
			require.NoError(t, err)
			entries = append(entries, entry)
		}

		assert.Len(t, entries, 6)
		names := lo.Map(entries, func(entry ObjectAttr, _ int) string { return entry.Key })
		assert.ElementsMatch(t, keys, names)
	})

	t.Run("NonRecursive", func(t *testing.T) {
		cli := &localClient{}

		var entries []ObjectAttr
		for entry, err := range cli.NewObjectIter(context.Background(), filepath.Join(dir, "backup"), false) {
			require.NoError(t, err)
			entries = append(entries, entry)
		}

		assert.Len(t, entries, 2)
		names := lo.Map(entries, func(entry ObjectAttr, _ int) string { return entry.Key })
		assert.ElementsMatch(t, []string{filepath.Join(dir, "backup", "binlogs"), filepath.Join(dir, "backup", "meta")}, names)
	})
}

func TestLocalClient_DeletePrefix(t *testing.T) {
	ctx := context.Background()

	t.Run("RemovesNestedEmptyDirectoriesAndPrefix", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		targetDir := filepath.Join(root, "backup_20261202")
		siblingDir := filepath.Join(root, "backup_20261203")
		targetKeys := []string{
			filepath.Join(targetDir, "meta", "full_meta.json"),
			filepath.Join(targetDir, "binlogs", "insert_log", "1", "2", "3"),
			filepath.Join(targetDir, "binlogs", "delta_log", "1", "2", "4"),
		}
		siblingKey := filepath.Join(siblingDir, "meta", "full_meta.json")

		for _, key := range append(targetKeys, siblingKey) {
			require.NoError(t, os.MkdirAll(filepath.Dir(key), 0o755))
			require.NoError(t, os.WriteFile(key, []byte("data"), 0o644))
		}

		// Trailing slash matches mpath.BackupDir output.
		err := DeletePrefix(ctx, cli, targetDir+string(os.PathSeparator))
		require.NoError(t, err)

		assert.NoDirExists(t, targetDir)
		assert.FileExists(t, siblingKey)

		exist, err := Exist(ctx, cli, targetDir+string(os.PathSeparator))
		require.NoError(t, err)
		assert.False(t, exist)

		var remaining []string
		for attr, iterErr := range cli.NewObjectIter(ctx, root, false) {
			require.NoError(t, iterErr)
			remaining = append(remaining, attr.Key)
		}
		assert.Equal(t, []string{siblingDir}, remaining)
	})

	t.Run("RemovesAlreadyEmptyDirectoryTree", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		targetDir := filepath.Join(root, "backup_empty")
		require.NoError(t, os.MkdirAll(filepath.Join(targetDir, "meta"), 0o755))
		require.NoError(t, os.MkdirAll(filepath.Join(targetDir, "binlogs", "1", "2"), 0o755))

		require.NoError(t, DeletePrefix(ctx, cli, targetDir+string(os.PathSeparator)))
		assert.NoDirExists(t, targetDir)
		assert.DirExists(t, root)
	})

	t.Run("PrefixIsFileDoesNotRemoveParentDir", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		parent := filepath.Join(root, "nested")
		file := filepath.Join(parent, "only.txt")
		require.NoError(t, os.MkdirAll(parent, 0o755))
		require.NoError(t, os.WriteFile(file, []byte("x"), 0o644))

		require.NoError(t, DeletePrefix(ctx, cli, file))
		assert.NoFileExists(t, file)
		assert.DirExists(t, parent)
	})

	t.Run("MissingPrefixIsNoOp", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		assert.NoError(t, DeletePrefix(ctx, cli, filepath.Join(root, "absent")))
	})

	t.Run("PreservesNonEmptyDirectory", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		targetDir := filepath.Join(root, "backup_partial")
		emptySub := filepath.Join(targetDir, "empty_sub")
		keepSub := filepath.Join(targetDir, "keep_sub")
		keepFile := filepath.Join(keepSub, "fresh.bin")
		require.NoError(t, os.MkdirAll(emptySub, 0o755))
		require.NoError(t, os.MkdirAll(keepSub, 0o755))
		require.NoError(t, os.WriteFile(keepFile, []byte("new"), 0o644))

		require.NoError(t, cli.cleanEmptyPrefix(ctx, targetDir))
		assert.NoDirExists(t, emptySub)
		assert.FileExists(t, keepFile)
		assert.DirExists(t, targetDir)
	})

	t.Run("DoesNotTraverseSymlink", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		realDir := filepath.Join(root, "real")
		require.NoError(t, os.MkdirAll(filepath.Join(realDir, "sub"), 0o755))
		link := filepath.Join(root, "link")
		require.NoError(t, os.Symlink(realDir, link))

		require.NoError(t, cli.cleanEmptyPrefix(ctx, link+string(os.PathSeparator)))
		assert.DirExists(t, filepath.Join(realDir, "sub"))
	})

	t.Run("HonorsCanceledContext", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		targetDir := filepath.Join(root, "canceled")
		require.NoError(t, os.MkdirAll(filepath.Join(targetDir, "sub"), 0o755))

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		err := DeletePrefix(canceledCtx, cli, targetDir)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("StatErrorSurfacesFromCleanEmptyPrefix", func(t *testing.T) {
		root := t.TempDir()
		cli := &localClient{}

		file := filepath.Join(root, "file.txt")
		require.NoError(t, os.WriteFile(file, []byte("x"), 0o644))

		err := cli.cleanEmptyPrefix(ctx, filepath.Join(file, "nested"))
		assert.Error(t, err)
	})
}

func TestLocalCopier(t *testing.T) {
	newPair := func() *localCopier {
		return newLocalCopier(
			newLocalClient(Config{Bucket: "src"}),
			newLocalClient(Config{Bucket: "dest"}),
			2,
		)
	}

	t.Run("CopiesMultiChunkFilePreservesModesAndTracksBytes", func(t *testing.T) {
		root := t.TempDir()
		srcDir := filepath.Join(root, "src_dir")
		require.NoError(t, os.MkdirAll(srcDir, 0o755))
		require.NoError(t, os.Chmod(srcDir, 0o700))

		srcKey := filepath.Join(srcDir, "payload.bin")
		payload := bytes.Repeat([]byte("abcd1234"), (_localCopyBufSize*2+137)/8+1)
		require.NoError(t, os.WriteFile(srcKey, payload, 0o600))
		require.NoError(t, os.Chmod(srcKey, 0o640))

		destKey := filepath.Join(root, "dest_dir", "nested", "payload.bin")
		cp := newPair()

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: srcKey, Length: int64(len(payload))},
			DestKey: destKey,
		}}, WithCopied(&copied))
		require.NoError(t, err)
		assert.Equal(t, int64(len(payload)), copied.Load())

		got, err := os.ReadFile(destKey)
		require.NoError(t, err)
		assert.Equal(t, payload, got)

		destFileInfo, err := os.Stat(destKey)
		require.NoError(t, err)
		assert.Equal(t, fs.FileMode(0o640), destFileInfo.Mode().Perm())

		destDirInfo, err := os.Stat(filepath.Dir(destKey))
		require.NoError(t, err)
		assert.Equal(t, fs.FileMode(0o700), destDirInfo.Mode().Perm())
	})

	t.Run("CopyPrefixCopiesTreeAndTracksBytes", func(t *testing.T) {
		root := t.TempDir()
		srcRoot := filepath.Join(root, "src")
		destRoot := filepath.Join(root, "dest")
		require.NoError(t, os.MkdirAll(filepath.Join(srcRoot, "sub"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(srcRoot, "a.bin"), []byte("hello"), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(srcRoot, "sub", "b.bin"), []byte("world!"), 0o644))

		var copied atomic.Int64
		err := newPair().CopyPrefix(t.Context(), srcRoot, destRoot, WithCopied(&copied))
		require.NoError(t, err)
		assert.EqualValues(t, 11, copied.Load())

		gotA, err := os.ReadFile(filepath.Join(destRoot, "a.bin"))
		require.NoError(t, err)
		assert.Equal(t, []byte("hello"), gotA)
		gotB, err := os.ReadFile(filepath.Join(destRoot, "sub", "b.bin"))
		require.NoError(t, err)
		assert.Equal(t, []byte("world!"), gotB)
	})

	t.Run("MissingSourceWrapsErrObjectNotFound", func(t *testing.T) {
		root := t.TempDir()
		missing := filepath.Join(root, "absent", "file.bin")
		destKey := filepath.Join(root, "dest", "file.bin")
		cp := newPair()

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: missing, Length: 10},
			DestKey: destKey,
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.ErrorIs(t, err, fs.ErrNotExist)
		assert.NoDirExists(t, filepath.Dir(destKey))
		assert.Zero(t, copied.Load())
	})

	t.Run("SameSourceAndDestRejectedWithoutTruncatingSource", func(t *testing.T) {
		root := t.TempDir()
		key := filepath.Join(root, "same.bin")
		payload := []byte("do not truncate me")
		require.NoError(t, os.WriteFile(key, payload, 0o644))
		cp := newPair()

		var copied atomic.Int64
		err := cp.CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: key, Length: int64(len(payload))},
			DestKey: key,
		}}, WithCopied(&copied))
		require.Error(t, err)
		assert.Zero(t, copied.Load())

		got, readErr := os.ReadFile(key)
		require.NoError(t, readErr)
		assert.Equal(t, payload, got)
	})

	t.Run("HonorsPreCanceledContext", func(t *testing.T) {
		root := t.TempDir()
		srcKey := filepath.Join(root, "src.bin")
		require.NoError(t, os.WriteFile(srcKey, []byte("hello"), 0o644))
		destKey := filepath.Join(root, "dest", "dst.bin")

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		cp := newPair()
		var copied atomic.Int64
		err := cp.CopyObjects(ctx, []CopyAttr{{
			Src:     ObjectAttr{Key: srcKey, Length: 5},
			DestKey: destKey,
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, context.Canceled)
		assert.NoFileExists(t, destKey)
		assert.Zero(t, copied.Load())
	})

	t.Run("RollsBackBytesAndRemovesPartialDestOnMidCopyCancel", func(t *testing.T) {
		root := t.TempDir()
		fifoPath := filepath.Join(root, "src", "stream.fifo")
		require.NoError(t, os.MkdirAll(filepath.Dir(fifoPath), 0o755))
		require.NoError(t, syscall.Mkfifo(fifoPath, 0o600))
		destPath := filepath.Join(root, "dest", "stream.out")

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cp := newPair()
		var copied atomic.Int64
		chunk := bytes.Repeat([]byte("a"), 64*1024)
		writerDone := make(chan error, 1)
		go func() {
			w, err := os.OpenFile(fifoPath, os.O_WRONLY, 0)
			if err != nil {
				writerDone <- err
				return
			}
			defer w.Close()

			if _, err := w.Write(chunk); err != nil {
				writerDone <- err
				return
			}
			for copied.Load() == 0 {
				if ctx.Err() != nil {
					writerDone <- ctx.Err()
					return
				}
				time.Sleep(time.Millisecond)
			}
			cancel()
			writerDone <- nil
		}()

		err := cp.CopyObjects(ctx, []CopyAttr{{
			Src:     ObjectAttr{Key: fifoPath, Length: int64(len(chunk) * 2)},
			DestKey: destPath,
		}}, WithCopied(&copied))
		require.NoError(t, <-writerDone)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, copied.Load())
		assert.NoFileExists(t, destPath)
	})
}
