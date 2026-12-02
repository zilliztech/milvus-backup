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
	t.Run("Unset", func(t *testing.T) {
		s := &cfg.StorageConfig{}
		assert.Empty(t, milvusEndpoint(s))
	})

	t.Run("PortFallsBackToTheSectionPort", func(t *testing.T) {
		s := &cfg.StorageConfig{
			Port:          param.Value[int]{Val: 9000},
			MilvusAddress: param.Value[string]{Val: "milvus-minio"},
		}
		assert.Equal(t, "milvus-minio:9000", milvusEndpoint(s))
	})

	t.Run("ExplicitPort", func(t *testing.T) {
		s := &cfg.StorageConfig{
			Port:          param.Value[int]{Val: 9000},
			MilvusAddress: param.Value[string]{Val: "milvus-minio"},
			MilvusPort:    param.Value[int]{Val: 9001},
		}
		assert.Equal(t, "milvus-minio:9001", milvusEndpoint(s))
	})
}

func TestNewCredential(t *testing.T) {
	t.Run("Static", func(t *testing.T) {
		cred := newCredential(&cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
			Type:            param.Value[string]{Val: cfg.AuthStatic},
			AccessKeyID:     param.Value[string]{Val: "ak"},
			SecretAccessKey: param.Value[string]{Val: "sk"},
			SessionToken:    param.Value[string]{Val: "token"},
		}})

		assert.Equal(t, Static, cred.Type)
		assert.Equal(t, "ak", cred.AK)
		assert.Equal(t, "sk", cred.SK)
		assert.Equal(t, "token", cred.Token)
	})

	// Azure signs with the account name and one of its access keys.
	t.Run("SharedKey", func(t *testing.T) {
		cred := newCredential(&cfg.StorageConfig{
			AccountName: param.Value[string]{Val: "accountName"},
			Auth: cfg.StorageAuthConfig{
				Type:       param.Value[string]{Val: cfg.AuthSharedKey},
				AccountKey: param.Value[string]{Val: "accountKey"},
			},
		})

		assert.Equal(t, Static, cred.Type)
		assert.Equal(t, "accountName", cred.AzureAccountName)
		assert.Equal(t, "accountName", cred.AK)
		assert.Equal(t, "accountKey", cred.SK)
	})

	t.Run("ServiceAccount", func(t *testing.T) {
		cred := newCredential(&cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
			Type:            param.Value[string]{Val: cfg.AuthServiceAccount},
			CredentialsFile: param.Value[string]{Val: "path/to/json"},
		}})

		assert.Equal(t, GCPCredJSON, cred.Type)
		assert.Equal(t, "path/to/json", cred.GCPCredJSON)
	})

	t.Run("IAM", func(t *testing.T) {
		cred := newCredential(&cfg.StorageConfig{Auth: cfg.StorageAuthConfig{
			Type:     param.Value[string]{Val: cfg.AuthIAM},
			Endpoint: param.Value[string]{Val: "iamEndpoint"},
		}})

		assert.Equal(t, IAM, cred.Type)
		assert.Equal(t, "iamEndpoint", cred.IAMEndpoint)
	})

	// The SDK resolves credentials on its own, which is what the clients do for
	// IAM when there is no endpoint to fetch them from.
	t.Run("Default", func(t *testing.T) {
		cred := newCredential(&cfg.StorageConfig{
			AccountName: param.Value[string]{Val: "accountName"},
			Auth: cfg.StorageAuthConfig{
				Type: param.Value[string]{Val: cfg.AuthDefault},
			},
		})

		assert.Equal(t, IAM, cred.Type)
		assert.Empty(t, cred.IAMEndpoint)
		assert.Equal(t, "accountName", cred.AzureAccountName)
	})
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

// storageConfig is the single point where a v2 storage section becomes the
// config the clients run on: every usecase's params funnel through it, so
// this mapping is what makes a forked override actually reach a client.
func TestStorageConfigMapsSection(t *testing.T) {
	s := &cfg.StorageConfig{
		Provider:   param.Value[string]{Val: cfg.ProviderMinio},
		Address:    param.Value[string]{Val: "minio"},
		Port:       param.Value[int]{Val: 9000},
		UseSSL:     param.Value[bool]{Val: true},
		Region:     param.Value[string]{Val: "us-east-1"},
		BucketName: param.Value[string]{Val: "bucket"},
		Auth: cfg.StorageAuthConfig{
			Type:            param.Value[string]{Val: cfg.AuthStatic},
			AccessKeyID:     param.Value[string]{Val: "ak"},
			SecretAccessKey: param.Value[string]{Val: "sk"},
		},
	}

	got := storageConfig(s, 64)

	assert.Equal(t, cfg.ProviderMinio, got.Provider)
	assert.Equal(t, "minio:9000", got.Endpoint)
	assert.True(t, got.UseSSL)
	assert.Equal(t, "us-east-1", got.Region)
	assert.Equal(t, "bucket", got.Bucket)
	assert.Equal(t, "ak", got.Credential.AK)
	assert.Equal(t, "sk", got.Credential.SK)
	assert.Empty(t, got.MilvusEndpoint)
	assert.Equal(t, int64(64), got.MultipartCopyThresholdMiB)
}

// The wrappers pick their section off the whole config. The restore, create
// and get_backup handlers fork backup.storage.* keys, so the backup client
// must read the backup section, not the milvus one.
func TestBackupAndMilvusStorageConfigReadTheirSections(t *testing.T) {
	c := &cfg.Config{
		Milvus: cfg.MilvusConfig{Storage: cfg.StorageConfig{
			BucketName: param.Value[string]{Val: "milvus-bucket"},
			Address:    param.Value[string]{Val: "milvus-minio"},
			Port:       param.Value[int]{Val: 9000},
		}},
		Backup: cfg.BackupConfig{Storage: cfg.StorageConfig{
			BucketName: param.Value[string]{Val: "backup-bucket"},
			Address:    param.Value[string]{Val: "backup-minio"},
			Port:       param.Value[int]{Val: 9001},
		}},
	}

	backup := BackupStorageConfig(c)
	assert.Equal(t, "backup-bucket", backup.Bucket)
	assert.Equal(t, "backup-minio:9001", backup.Endpoint)

	milvus := MilvusStorageConfig(c)
	assert.Equal(t, "milvus-bucket", milvus.Bucket)
	assert.Equal(t, "milvus-minio:9000", milvus.Endpoint)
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
