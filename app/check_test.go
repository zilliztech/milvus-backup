package app

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/storage"
	"github.com/zilliztech/milvus-backup/internal/storage/storagetest"
)

const (
	milvusRoot = "milvus_root"
	backupRoot = "backup_root"
)

type fakeCopier struct {
	copyObjectsFn func(ctx context.Context, attrs []storage.CopyAttr, opts ...storage.CopyOpt) error
}

func (f *fakeCopier) CopyObjects(ctx context.Context, attrs []storage.CopyAttr, opts ...storage.CopyOpt) error {
	if f.copyObjectsFn != nil {
		return f.copyObjectsFn(ctx, attrs, opts...)
	}
	return nil
}

func (f *fakeCopier) CopyPrefix(context.Context, string, string, ...storage.CopyOpt) error {
	return errors.New("unexpected CopyPrefix call")
}

// newCheckUnderTest wires a Check against mocks and a test copier, mirroring
// what NewCheck does against real clients.
func newCheckUnderTest(grpc milvus.Grpc, milvusCli, backupCli storage.Client, copier storage.Copier) *Check {
	return &Check{
		grpc:           grpc,
		milvusStorage:  milvusCli,
		backupStorage:  backupCli,
		copier:         copier,
		milvusRootPath: milvusRoot,
		backupRootPath: backupRoot,
	}
}

// expectStoragesReadable teaches the mocks for the two connectivity checks
// that run before the write-and-copy step: listing the Milvus root
// recursively and listing the backup root non-recursively.
func expectStoragesReadable(t *testing.T, milvusCli, backupCli *storagetest.MockClient, milvusFiles []storage.ObjectAttr) {
	t.Helper()

	milvusCli.EXPECT().
		NewObjectIter(mock.Anything, milvusRoot+"/", true).
		Return(storagetest.NewMockObjectIterator(milvusFiles))
	backupCli.EXPECT().
		NewObjectIter(mock.Anything, backupRoot+"/", false).
		Return(storagetest.NewMockObjectIterator(nil))
}

// expectWriteAndCopy teaches the mocks and returns a copier for the
// write-and-copy step: one byte is written into the Milvus root, copied into
// the backup root via Copier.CopyObjects, verified by listing the destination
// key, and both check objects are deleted again.
func expectWriteAndCopy(t *testing.T, milvusCli, backupCli *storagetest.MockClient) *fakeCopier {
	t.Helper()

	var uploadedKey, copiedDestKey string

	milvusCli.EXPECT().UploadObject(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, i storage.UploadObjectInput) error {
		assert.True(t, strings.HasPrefix(i.Key, milvusRoot+"/milvus_backup_check_src_"))
		assert.Equal(t, int64(1), i.Size)
		uploadedKey = i.Key
		return nil
	}).Once()

	copier := &fakeCopier{
		copyObjectsFn: func(_ context.Context, attrs []storage.CopyAttr, _ ...storage.CopyOpt) error {
			require.Len(t, attrs, 1)
			assert.Equal(t, uploadedKey, attrs[0].Src.Key)
			assert.Equal(t, int64(1), attrs[0].Src.Length)
			assert.True(t, strings.HasPrefix(attrs[0].DestKey, backupRoot+"/milvus_backup_check_dst_"))
			copiedDestKey = attrs[0].DestKey
			return nil
		},
	}

	backupCli.EXPECT().
		NewObjectIter(mock.Anything, mock.Anything, true).
		RunAndReturn(func(_ context.Context, prefix string, _ bool) iter.Seq2[storage.ObjectAttr, error] {
			assert.Equal(t, copiedDestKey, prefix)
			return storagetest.NewMockObjectIterator([]storage.ObjectAttr{{Key: prefix, Length: 1}})
		}).
		Once()

	milvusCli.EXPECT().DeleteObject(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, key string) error {
		assert.Equal(t, uploadedKey, key)
		return nil
	}).Once()
	backupCli.EXPECT().DeleteObject(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, key string) error {
		assert.Equal(t, copiedDestKey, key)
		return nil
	}).Once()

	return copier
}

func TestCheckCopierOpt(t *testing.T) {
	tests := []struct {
		name    string
		mode    string
		want    storage.CopierOpt
		wantErr bool
	}{
		{
			name: "EmptyDefaultsToAuto",
			mode: "",
			want: storage.CopierOpt{Mode: storage.CopyModeAuto, Concurrency: 1},
		},
		{
			name: "Auto",
			mode: cfg.TransferAuto,
			want: storage.CopierOpt{Mode: storage.CopyModeAuto, Concurrency: 1},
		},
		{
			name: "Direct",
			mode: cfg.TransferDirect,
			want: storage.CopierOpt{Mode: storage.CopyModeDirect, Concurrency: 1},
		},
		{
			name: "Streaming",
			mode: cfg.TransferStreaming,
			want: storage.CopierOpt{Mode: storage.CopyModeStreaming, Concurrency: 1},
		},
		{
			name:    "InvalidMode",
			mode:    "invalid",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			params := cfg.New()
			params.Transfer.Mode.Val = tt.mode
			params.Transfer.Concurrency.Val = 64
			params.Transfer.MultipartCopyThresholdMiB.Val = 500

			got, err := checkCopierOpt(params)
			if tt.wantErr {
				assert.ErrorContains(t, err, "parse transfer mode")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewCheck(t *testing.T) {
	t.Run("BuildsCopierFromConfig", func(t *testing.T) {
		params := cfg.New()
		params.Transfer.Mode.Val = cfg.TransferAuto
		params.Milvus.Storage.RootPath.Val = milvusRoot
		params.Backup.Storage.RootPath.Val = backupRoot

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		milvusCli.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderMinio})
		backupCli.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderLocal})

		uc, err := newCheck(milvus.NewMockGrpc(t), milvusCli, backupCli, params)
		require.NoError(t, err)
		assert.NotNil(t, uc.copier)
		assert.Equal(t, milvusRoot, uc.milvusRootPath)
		assert.Equal(t, backupRoot, uc.backupRootPath)
	})

	t.Run("RefusesIncompatibleDirectCopy", func(t *testing.T) {
		params := cfg.New()
		params.Transfer.Mode.Val = cfg.TransferDirect

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		milvusCli.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAWS})
		backupCli.EXPECT().Config().Return(storage.Config{Provider: cfg.ProviderAzure})

		uc, err := newCheck(milvus.NewMockGrpc(t), milvusCli, backupCli, params)
		assert.Nil(t, uc)
		assert.ErrorContains(t, err, "direct copy is not supported")
	})

	t.Run("RefusesInvalidTransferMode", func(t *testing.T) {
		params := cfg.New()
		params.Transfer.Mode.Val = "invalid"

		uc, err := newCheck(milvus.NewMockGrpc(t), storagetest.NewMockClient(t), storagetest.NewMockClient(t), params)
		assert.Nil(t, uc)
		assert.ErrorContains(t, err, "unsupported copy mode")
	})
}

func TestCheckExecute(t *testing.T) {
	t.Run("ReportsVersionAndSuccess", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, []storage.ObjectAttr{
			{Key: milvusRoot + "/db1/1.parquet", Length: 10},
		})
		copier := expectWriteAndCopy(t, milvusCli, backupCli)

		var out bytes.Buffer
		uc := newCheckUnderTest(grpc, milvusCli, backupCli, copier)
		err := uc.Execute(context.Background(), &out)

		require.NoError(t, err)
		assert.Contains(t, out.String(), "Milvus version: 2.6.0")
		assert.Contains(t, out.String(), "Success!")
		assert.NotContains(t, out.String(), "!!!")
	})

	t.Run("WarnsWhenMilvusRootIsEmpty", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, nil)
		copier := expectWriteAndCopy(t, milvusCli, backupCli)

		var out bytes.Buffer
		uc := newCheckUnderTest(grpc, milvusCli, backupCli, copier)
		err := uc.Execute(context.Background(), &out)

		require.NoError(t, err)
		assert.Contains(t, out.String(), "!!! Milvus root path is empty !!!")
		assert.NotContains(t, out.String(), "Success!")
	})

	t.Run("FailsWhenMilvusUnreachable", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("", errors.New("connection refused"))

		// No storage expectations: an unexpected call would fail the mocks,
		// so nothing past the first check may run.
		uc := newCheckUnderTest(grpc, storagetest.NewMockClient(t), storagetest.NewMockClient(t), &fakeCopier{})
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "check milvus connect")
		assert.Contains(t, err.Error(), "connection refused")
	})

	t.Run("FailsWhenMilvusRootUnreadable", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		milvusCli.EXPECT().
			NewObjectIter(mock.Anything, milvusRoot+"/", true).
			Return(errorSeq(errors.New("stat denied")))

		uc := newCheckUnderTest(grpc, milvusCli, storagetest.NewMockClient(t), &fakeCopier{})
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "check milvus storage")
		assert.Contains(t, err.Error(), "stat denied")
	})

	t.Run("FailsWhenBackupRootUnreadable", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		milvusCli.EXPECT().
			NewObjectIter(mock.Anything, milvusRoot+"/", true).
			Return(storagetest.NewMockObjectIterator(nil))
		backupCli := storagetest.NewMockClient(t)
		backupCli.EXPECT().
			NewObjectIter(mock.Anything, backupRoot+"/", false).
			Return(errorSeq(errors.New("bucket denied"))).
			Once()

		uc := newCheckUnderTest(grpc, milvusCli, backupCli, &fakeCopier{})
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "check backup storage")
		assert.Contains(t, err.Error(), "bucket denied")
	})

	t.Run("FailsWhenWriteToMilvusStorageFails", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, nil)
		milvusCli.EXPECT().
			UploadObject(mock.Anything, mock.Anything).
			Return(errors.New("quota exceeded"))

		uc := newCheckUnderTest(grpc, milvusCli, backupCli, &fakeCopier{})
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "write to milvus storage")
		assert.Contains(t, err.Error(), "quota exceeded")
	})

	t.Run("FailsWhenCopierIsNil", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, nil)

		uc := newCheckUnderTest(grpc, milvusCli, backupCli, nil)
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.ErrorContains(t, err, "storage copier is nil")
	})

	t.Run("FailsWhenCopyFails", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, nil)
		milvusCli.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil).Once()
		// The written check object is still cleaned up when the copy fails.
		milvusCli.EXPECT().DeleteObject(mock.Anything, mock.Anything).Return(nil).Once()

		copier := &fakeCopier{
			copyObjectsFn: func(context.Context, []storage.CopyAttr, ...storage.CopyOpt) error {
				return errors.New("copy denied")
			},
		}

		uc := newCheckUnderTest(grpc, milvusCli, backupCli, copier)
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "copy from milvus storage to backup storage")
		assert.Contains(t, err.Error(), "copy denied")
		assert.NotContains(t, err.Error(), "verify copy", "verify must not run after a failed copy")
	})

	t.Run("FailsWhenVerifyFailsAndCleansUpBothObjects", func(t *testing.T) {
		grpc := milvus.NewMockGrpc(t)
		grpc.EXPECT().GetVersion(mock.Anything).Return("2.6.0", nil)

		milvusCli := storagetest.NewMockClient(t)
		backupCli := storagetest.NewMockClient(t)
		expectStoragesReadable(t, milvusCli, backupCli, nil)
		milvusCli.EXPECT().UploadObject(mock.Anything, mock.Anything).Return(nil).Once()
		backupCli.EXPECT().
			NewObjectIter(mock.Anything, mock.Anything, true).
			Return(storagetest.NewMockObjectIterator(nil)).
			Once()
		milvusCli.EXPECT().DeleteObject(mock.Anything, mock.Anything).Return(nil).Once()
		backupCli.EXPECT().DeleteObject(mock.Anything, mock.Anything).Return(nil).Once()

		uc := newCheckUnderTest(grpc, milvusCli, backupCli, &fakeCopier{})
		err := uc.Execute(context.Background(), &bytes.Buffer{})

		require.Error(t, err)
		assert.Contains(t, err.Error(), "verify copy to backup storage")
		assert.Contains(t, err.Error(), "missing")
	})
}
