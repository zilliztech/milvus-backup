package app

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/core/proto/backuppb"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

// expectMetaExist teaches the mock client whether the backup dir has a meta
// at all: the exist check lists the backup_meta.json key.
func expectMetaExist(t *testing.T, cli *storagetest.MockClient, backupDir string, exist bool) {
	t.Helper()

	var iter iter.Seq2[storage.ObjectAttr, error]
	if exist {
		iter = storagetest.NewMockObjectIterator([]storage.ObjectAttr{
			{Key: backupDir + "/meta/backup_meta.json"},
		})
	} else {
		iter = storagetest.NewMockObjectIterator(nil)
	}
	cli.EXPECT().NewObjectIter(mock.Anything, backupDir+"/meta/backup_meta.json", false).Return(iter)
}

// expectMetaSize teaches the mock client to answer the meta dir size probe.
func expectMetaSize(t *testing.T, cli *storagetest.MockClient, backupDir string, size int64) {
	t.Helper()

	iter := storagetest.NewMockObjectIterator([]storage.ObjectAttr{
		{Key: backupDir + "/meta/full_meta.json", Length: size},
	})
	cli.EXPECT().NewObjectIter(mock.Anything, backupDir+"/meta/", true).Return(iter)
}

// expectReadableBackup teaches the mock client the whole read of one backup:
// meta exists, meta is readable, meta dir has a size.
func expectReadableBackup(t *testing.T, cli *storagetest.MockClient, rootPath, name string, size int64) {
	t.Helper()

	backupDir := rootPath + "/" + name
	expectMetaExist(t, cli, backupDir, true)
	expectFullMeta(t, cli, backupDir, &backuppb.BackupInfo{Name: name, Size: size})
	expectMetaSize(t, cli, backupDir, size)
}

func TestGetBackupExecute(t *testing.T) {
	t.Run("ReadsMeta", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		expectReadableBackup(t, cli, "root", "backup1", 100)

		uc := &GetBackup{cli: cli, rootPath: "root"}
		info, metaSize, err := uc.Execute(context.Background(), "backup1")

		require.NoError(t, err)
		require.NotNil(t, info)
		assert.Equal(t, "backup1", info.GetName())
		assert.Equal(t, int64(100), metaSize)
	})

	t.Run("NameWithNothingBehindItIsNotFound", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		expectMetaExist(t, cli, "root/backup1", false)

		uc := &GetBackup{cli: cli, rootPath: "root"}
		info, metaSize, err := uc.Execute(context.Background(), "backup1")

		assert.Nil(t, info)
		assert.Zero(t, metaSize)
		require.ErrorIs(t, err, ErrBackupNotFound)
		assert.Contains(t, err.Error(), "backup1")
	})

	t.Run("RejectsEmptyName", func(t *testing.T) {
		uc := &GetBackup{cli: storagetest.NewMockClient(t), rootPath: "root"}
		info, _, err := uc.Execute(context.Background(), "")

		assert.Nil(t, info)
		assert.Error(t, err)
	})

	t.Run("FailsWhenExistCheckFails", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		cli.EXPECT().
			NewObjectIter(mock.Anything, "root/backup1/meta/backup_meta.json", false).
			Return(errorSeq(errors.New("connection closed")))

		uc := &GetBackup{cli: cli, rootPath: "root"}
		info, _, err := uc.Execute(context.Background(), "backup1")

		assert.Nil(t, info)
		assert.Error(t, err)
	})

	t.Run("FailsWhenSizeProbeFails", func(t *testing.T) {
		cli := storagetest.NewMockClient(t)
		backupDir := "root/backup1"
		expectMetaExist(t, cli, backupDir, true)
		expectFullMeta(t, cli, backupDir, &backuppb.BackupInfo{Name: "backup1"})
		cli.EXPECT().
			NewObjectIter(mock.Anything, backupDir+"/meta/", true).
			Return(errorSeq(errors.New("connection closed")))

		uc := &GetBackup{cli: cli, rootPath: "root"}
		info, _, err := uc.Execute(context.Background(), "backup1")

		assert.Nil(t, info)
		assert.Error(t, err)
	})
}
