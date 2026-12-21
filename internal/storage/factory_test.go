package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
)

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
	// Azure SharedKey reuses AccountName as both AzureAccountName (for URL
	// construction) and AK (for HMAC signing).
	t.Run("AzureSharedKey", func(t *testing.T) {
		got := newCredential(&cfg.StorageConfig{
			AccountName: param.Value[string]{Val: "accountName"},
			Auth: cfg.StorageAuthConfig{
				Type:       param.Value[string]{Val: cfg.AuthSharedKey},
				AccountKey: param.Value[string]{Val: "accountKey"},
			},
		})
		assert.Equal(t, Credential{
			Type:             Static,
			AzureAccountName: "accountName",
			AK:               "accountName",
			SK:               "accountKey",
		}, got)
	})

	// AuthDefault delegates to the SDK default chain via IAM while preserving
	// AzureAccountName for service URL construction.
	t.Run("DefaultMapsToIAM", func(t *testing.T) {
		got := newCredential(&cfg.StorageConfig{
			AccountName: param.Value[string]{Val: "accountName"},
			Auth:        cfg.StorageAuthConfig{Type: param.Value[string]{Val: cfg.AuthDefault}},
		})
		assert.Equal(t, Credential{Type: IAM, AzureAccountName: "accountName"}, got)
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
