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
