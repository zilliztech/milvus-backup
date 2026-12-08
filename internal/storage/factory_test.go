package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
	"github.com/zilliztech/milvus-backup/internal/log"
)

func observeStorageLogs(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	previous := log.L()
	level := log.GetLevel()
	core, logs := observer.New(zapcore.InfoLevel)
	log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(level)})
	t.Cleanup(func() {
		log.ReplaceGlobals(previous, &log.ZapProperties{Level: zap.NewAtomicLevelAt(level)})
	})
	return logs
}

func TestMilvusEndpoint(t *testing.T) {
	tests := []struct {
		name string
		cfg  *cfg.StorageConfig
		want string
	}{
		{
			name: "Unset",
			cfg:  &cfg.StorageConfig{},
			want: "",
		},
		{
			name: "PortFallsBackToTheSectionPort",
			cfg: &cfg.StorageConfig{
				Port:          param.Value[int]{Val: 9000},
				MilvusAddress: param.Value[string]{Val: "milvus-minio"},
			},
			want: "milvus-minio:9000",
		},
		{
			name: "ExplicitPort",
			cfg: &cfg.StorageConfig{
				Port:          param.Value[int]{Val: 9000},
				MilvusAddress: param.Value[string]{Val: "milvus-minio"},
				MilvusPort:    param.Value[int]{Val: 9001},
			},
			want: "milvus-minio:9001",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, milvusEndpoint(tt.cfg))
		})
	}
}

func TestNewCredential(t *testing.T) {
	tests := []struct {
		name string
		cfg  *cfg.StorageConfig
		want Credential
	}{
		{
			name: "Static",
			cfg: &cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
				Type:            param.Value[string]{Val: cfg.AuthStatic},
				AccessKeyID:     param.Value[string]{Val: "ak"},
				SecretAccessKey: param.Value[string]{Val: "sk"},
				SessionToken:    param.Value[string]{Val: "token"},
			}},
			want: Credential{Type: Static, AK: "ak", SK: "sk", Token: "token"},
		},
		{
			// Azure signs with the account name and one of its access keys.
			name: "SharedKey",
			cfg: &cfg.StorageConfig{
				AccountName: param.Value[string]{Val: "accountName"},
				Auth: cfg.StorageAuthConfig{
					Type:       param.Value[string]{Val: cfg.AuthSharedKey},
					AccountKey: param.Value[string]{Val: "accountKey"},
				},
			},
			want: Credential{Type: Static, AzureAccountName: "accountName", AK: "accountName", SK: "accountKey"},
		},
		{
			name: "ServiceAccount",
			cfg: &cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
				Type:            param.Value[string]{Val: cfg.AuthServiceAccount},
				CredentialsFile: param.Value[string]{Val: "path/to/json"},
			}},
			want: Credential{Type: GCPCredJSON, GCPCredJSON: "path/to/json"},
		},
		{
			name: "IAM",
			cfg: &cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
				Type:     param.Value[string]{Val: cfg.AuthIAM},
				Endpoint: param.Value[string]{Val: "iamEndpoint"},
			}},
			want: Credential{Type: IAM, IAMEndpoint: "iamEndpoint"},
		},
		{
			// The SDK resolves credentials on its own, which is what the clients do for
			// IAM when there is no endpoint to fetch them from.
			name: "Default",
			cfg: &cfg.StorageConfig{
				AccountName: param.Value[string]{Val: "accountName"},
				Auth: cfg.StorageAuthConfig{
					Type: param.Value[string]{Val: cfg.AuthDefault},
				},
			},
			want: Credential{Type: IAM, AzureAccountName: "accountName"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, newCredential(tt.cfg))
		})
	}
}

func TestUseStreaming(t *testing.T) {
	minio := Config{Provider: cfg.ProviderMinio, Endpoint: "localhost:9000"}
	s3 := Config{Provider: cfg.ProviderS3, Endpoint: "s3.amazonaws.com:443"}

	t.Run("Streaming", func(t *testing.T) {
		assert.True(t, UseStreaming(cfg.TransferStreaming, minio, minio))
		assert.True(t, UseStreaming(cfg.TransferStreaming, minio, s3))
	})

	t.Run("Direct", func(t *testing.T) {
		assert.False(t, UseStreaming(cfg.TransferDirect, minio, minio))
		assert.False(t, UseStreaming(cfg.TransferDirect, minio, s3))
	})

	t.Run("AutoSameBackend", func(t *testing.T) {
		assert.False(t, UseStreaming(cfg.TransferAuto, minio, minio))
	})

	t.Run("AutoDifferentBackend", func(t *testing.T) {
		assert.True(t, UseStreaming(cfg.TransferAuto, minio, s3))
	})

	// v1 only compared the provider, so two MinIO deployments looked like one
	// backend and were copied server-side, which cannot work.
	t.Run("AutoSameProviderDifferentEndpoint", func(t *testing.T) {
		other := Config{Provider: cfg.ProviderMinio, Endpoint: "elsewhere:9000"}
		assert.True(t, UseStreaming(cfg.TransferAuto, minio, other))
	})
}
func TestStorageClientCreationLogsProviderAndAuthType(t *testing.T) {
	t.Run("NewClient", func(t *testing.T) {
		for _, auth := range []CredentialType{Static, IAM} {
			t.Run(auth.String(), func(t *testing.T) {
				logs := observeStorageLogs(t)
				cli, err := NewClient(t.Context(), Config{
					Provider: cfg.ProviderAliyun,
					Endpoint: "oss-cn-hangzhou.aliyuncs.com:443",
					Bucket:   "example-bucket",
					Region:   "cn-hangzhou",
					UseSSL:   true,
					Credential: Credential{
						Type:  auth,
						AK:    "private-access-key",
						SK:    "private-secret-key",
						Token: "private-token",
					},
				})
				require.NoError(t, err)
				require.NotNil(t, cli)

				entries := logs.FilterMessage("create storage client").All()
				require.Len(t, entries, 1)
				assert.Equal(t, map[string]any{
					"provider":  cfg.ProviderAliyun,
					"endpoint":  "oss-cn-hangzhou.aliyuncs.com:443",
					"bucket":    "example-bucket",
					"auth_type": auth.String(),
				}, entries[0].ContextMap())
			})
		}
	})

	t.Run("NewMilvusStorageLogsOnce", func(t *testing.T) {
		logs := observeStorageLogs(t)
		cli, err := NewMilvusStorage(t.Context(), &cfg.Config{
			Milvus: cfg.MilvusConfig{Storage: cfg.StorageConfig{
				Provider:   param.Value[string]{Val: cfg.ProviderAliyun},
				Address:    param.Value[string]{Val: "oss-cn-hangzhou.aliyuncs.com"},
				Port:       param.Value[int]{Val: 443},
				UseSSL:     param.Value[bool]{Val: true},
				Region:     param.Value[string]{Val: "cn-hangzhou"},
				BucketName: param.Value[string]{Val: "milvus-bucket"},
				Auth: cfg.StorageAuthConfig{
					Type: param.Value[string]{Val: cfg.AuthIAM},
				},
			}},
		})
		require.NoError(t, err)
		require.NotNil(t, cli)

		entries := logs.FilterMessage("create milvus storage client").All()
		require.Len(t, entries, 1)
		assert.Equal(t, map[string]any{
			"provider":  cfg.ProviderAliyun,
			"endpoint":  "oss-cn-hangzhou.aliyuncs.com:443",
			"bucket":    "milvus-bucket",
			"auth_type": IAM.String(),
		}, entries[0].ContextMap())
		assert.Zero(t, logs.FilterMessage("create storage client").Len())
	})

	t.Run("NewBackupStorageLogsOnce", func(t *testing.T) {
		logs := observeStorageLogs(t)
		cli, err := NewBackupStorage(t.Context(), &cfg.Config{
			Backup: cfg.BackupConfig{Storage: cfg.StorageConfig{
				Provider:   param.Value[string]{Val: cfg.ProviderLocal},
				Address:    param.Value[string]{Val: "localhost"},
				Port:       param.Value[int]{Val: 9000},
				BucketName: param.Value[string]{Val: "backup-bucket"},
				Auth: cfg.StorageAuthConfig{
					Type:            param.Value[string]{Val: cfg.AuthStatic},
					AccessKeyID:     param.Value[string]{Val: "private-ak"},
					SecretAccessKey: param.Value[string]{Val: "private-sk"},
				},
			}},
		})
		require.NoError(t, err)
		require.NotNil(t, cli)

		entries := logs.FilterMessage("create backup storage client").All()
		require.Len(t, entries, 1)
		assert.Equal(t, map[string]any{
			"provider":  cfg.ProviderLocal,
			"endpoint":  "localhost:9000",
			"bucket":    "backup-bucket",
			"auth_type": Static.String(),
		}, entries[0].ContextMap())
		assert.Zero(t, logs.FilterMessage("create storage client").Len())
	})
}

func TestStorageConfigPropagatesTransferConcurrency(t *testing.T) {
	c := &cfg.Config{
		Transfer: cfg.TransferConfig{
			Concurrency:               param.Value[int]{Val: 256},
			MultipartCopyThresholdMiB: param.Value[int64]{Val: 64},
		},
	}

	t.Run("MilvusStorageConfig", func(t *testing.T) {
		got := MilvusStorageConfig(c)
		assert.Equal(t, 256, got.TransferConcurrency)
		assert.Equal(t, int64(64), got.MultipartCopyThresholdMiB)
	})

	t.Run("BackupStorageConfig", func(t *testing.T) {
		got := BackupStorageConfig(c)
		assert.Equal(t, 256, got.TransferConcurrency)
		assert.Equal(t, int64(64), got.MultipartCopyThresholdMiB)
	})

	t.Run("PersistenceStorageConfig", func(t *testing.T) {
		got := PersistenceStorageConfig(&c.Backup.Storage)
		assert.Zero(t, got.TransferConcurrency)
		assert.Zero(t, got.MultipartCopyThresholdMiB)
	})
}
