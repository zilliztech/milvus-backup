package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocalClient_CRUD(t *testing.T) {
	dir := t.TempDir()
	cli := &LocalClient{}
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
		cli := &LocalClient{}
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
		cli := &LocalClient{}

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
		cli := &LocalClient{}
		for _, err := range cli.NewObjectIter(context.Background(), filepath.Join(dir, "backup", "meta", "test.txt", "nested"), true) {
			assert.Error(t, err)
			return
		}
		assert.Fail(t, "expected a stat error from the first iteration")
	})

	t.Run("Recursive", func(t *testing.T) {
		cli := &LocalClient{}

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
		cli := &LocalClient{}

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
