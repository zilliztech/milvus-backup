package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func TestSnapshotURI(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		want    string
		wantErr string
	}{
		// Configured endpoints go in the host verbatim so Milvus doesn't derive a public one.
		{"Minio", Config{Provider: cfg.ProviderMinio, Bucket: "backup-bucket", Endpoint: "minio:9000"}, "minio://minio:9000/backup-bucket/backup/mybackup", ""},
		{"MinioWithScheme", Config{Provider: cfg.ProviderMinio, Bucket: "backup-bucket", Endpoint: "http://minio:9000"}, "minio://minio:9000/backup-bucket/backup/mybackup", ""},
		{"Tencent", Config{Provider: cfg.ProviderTencent, Bucket: "backup-bucket", Endpoint: "cos.ap-guangzhou.myqcloud.com"}, "minio://cos.ap-guangzhou.myqcloud.com/backup-bucket/backup/mybackup", ""},
		{"Aliyun", Config{Provider: cfg.ProviderAliyun, Bucket: "backup-bucket", Endpoint: "oss-cn-hangzhou.aliyuncs.com"}, "minio://oss-cn-hangzhou.aliyuncs.com/backup-bucket/backup/mybackup", ""},
		{"Huawei", Config{Provider: cfg.ProviderHwc, Bucket: "backup-bucket", Endpoint: "obs.cn-north-4.myhuaweicloud.com"}, "minio://obs.cn-north-4.myhuaweicloud.com/backup-bucket/backup/mybackup", ""},
		{"AWS", Config{Provider: cfg.ProviderAWS, Bucket: "backup-bucket", Endpoint: "s3.us-west-2.amazonaws.com"}, "minio://s3.us-west-2.amazonaws.com/backup-bucket/backup/mybackup", ""},
		{"GCP", Config{Provider: cfg.ProviderGCP, Bucket: "backup-bucket", Endpoint: "storage.googleapis.com"}, "minio://storage.googleapis.com/backup-bucket/backup/mybackup", ""},
		{"NoEndpointLeavesItToMilvus", Config{Provider: cfg.ProviderS3, Bucket: "backup-bucket", Region: "us-west-2"}, "s3://backup-bucket/backup/mybackup", ""},
		{"GCPNoEndpointUsesS3SchemeWithRegion", Config{Provider: cfg.ProviderGCP, Bucket: "backup-bucket", Region: "us-west1"}, "s3://backup-bucket/backup/mybackup", ""},
		{"GCPNativeUsesGcsScheme", Config{Provider: cfg.ProviderGCPNative, Bucket: "backup-bucket"}, "gcs://backup-bucket/backup/mybackup", ""},
		{"NeedsAnEndpointOrARegion", Config{Provider: cfg.ProviderS3, Bucket: "backup-bucket"}, "", "region"},
		{"MinioNeedsAnEndpoint", Config{Provider: cfg.ProviderMinio, Bucket: "backup-bucket", Region: "us-east-1"}, "", "endpoint"},
		{
			name: "AzureNamesTheAccountEndpoint",
			cfg: Config{
				Provider: cfg.ProviderAzure, Bucket: "backup-bucket", Endpoint: "core.windows.net:443",
				Credential: Credential{AzureAccountName: "azure-account"},
			},
			want: "azure://azure-account.blob.core.windows.net/backup-bucket/backup/mybackup",
		},
		{
			name:    "AzureNeedsAnAccountName",
			cfg:     Config{Provider: cfg.ProviderAzure, Bucket: "backup-bucket", Endpoint: "core.windows.net:443"},
			wantErr: "account name",
		},
		{
			name: "AzureMilvusEndpointOverridesTheEndpoint",
			cfg: Config{
				Provider: cfg.ProviderAzure, Bucket: "backup-bucket", Endpoint: "core.windows.net:443",
				Credential:     Credential{AzureAccountName: "azure-account"},
				MilvusEndpoint: "other-account.blob.core.windows.net",
			},
			want: "azure://other-account.blob.core.windows.net/backup-bucket/backup/mybackup",
		},
		{
			name: "AzureNeedsAnEndpoint",
			cfg: Config{
				Provider: cfg.ProviderAzure, Bucket: "backup-bucket",
				Credential: Credential{AzureAccountName: "azure-account"},
			},
			wantErr: "endpoint",
		},
		{
			name: "MilvusEndpointOverridesTheEndpoint",
			cfg: Config{
				Provider: cfg.ProviderMinio, Bucket: "backup-bucket",
				Endpoint: "localhost:9000", MilvusEndpoint: "minio:9000",
			},
			want: "minio://minio:9000/backup-bucket/backup/mybackup",
		},
		{
			name:    "UnsupportedProvider",
			cfg:     Config{Provider: "madeup", Bucket: "backup-bucket", Endpoint: "acct.blob.core.windows.net"},
			wantErr: "madeup",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SnapshotURI(tt.cfg, "backup/mybackup")
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSnapshotStoreURI(t *testing.T) {
	minioCfg := Config{
		Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket",
		Credential: Credential{Type: Static, AK: "ak", SK: "sk"},
	}
	azureCfg := Config{
		Provider: cfg.ProviderAzure, Endpoint: "core.windows.net", Bucket: "milvus-bucket",
		Credential: Credential{AzureAccountName: "azure-account"},
	}

	tests := []struct {
		name      string
		milvusCfg Config
		backupCfg Config
		want      string
	}{
		{
			name:      "SameBackendOmitsTheEndpoint",
			milvusCfg: minioCfg,
			backupCfg: func() Config { c := minioCfg; c.Bucket = "backup-bucket"; return c }(),
			want:      "s3://backup-bucket/backup/mybackup",
		},
		{
			name:      "MilvusEndpointWinsOverOmission",
			milvusCfg: minioCfg,
			backupCfg: func() Config {
				c := minioCfg
				c.Bucket = "backup-bucket"
				c.MilvusEndpoint = "milvus-minio:9000"
				return c
			}(),
			want: "minio://milvus-minio:9000/backup-bucket/backup/mybackup",
		},
		{
			name:      "OtherBackendKeepsTheEndpoint",
			milvusCfg: minioCfg,
			backupCfg: Config{Provider: cfg.ProviderMinio, Endpoint: "other:9000", Bucket: "backup-bucket"},
			want:      "minio://other:9000/backup-bucket/backup/mybackup",
		},
		{
			// Azure has no endpoint-less form, so the URI keeps the account-qualified endpoint.
			name:      "AzureKeepsTheEndpoint",
			milvusCfg: azureCfg,
			backupCfg: func() Config { c := azureCfg; c.Bucket = "backup-bucket"; return c }(),
			want:      "azure://azure-account.blob.core.windows.net/backup-bucket/backup/mybackup",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := SnapshotStoreURI(tt.milvusCfg, tt.backupCfg, "backup/mybackup")
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestSnapshotExternalSpec(t *testing.T) {
	saPath := filepath.Join(t.TempDir(), "service-account.json")
	require.NoError(t, os.WriteFile(saPath, []byte(`{"type":"service_account","project_id":"snapshot-project"}`), 0o600))
	invalidSA := filepath.Join(t.TempDir(), "invalid.json")
	require.NoError(t, os.WriteFile(invalidSA, []byte("invalid"), 0o600))

	tests := []struct {
		name     string
		cfg      Config
		wantJSON string
		wantErr  string
	}{
		{
			name: "Static",
			cfg: Config{
				Provider:   cfg.ProviderTencent,
				Region:     "ap-guangzhou",
				UseSSL:     true,
				Credential: Credential{Type: Static, AK: "ak", SK: "sk"},
			},
			wantJSON: `{"extfs":{"cloud_provider":"tencent","access_key_id":"ak","access_key_value":"sk","region":"ap-guangzhou","use_ssl":"true"}}`,
		},
		{
			name: "IAM",
			cfg: Config{
				Provider:   cfg.ProviderAWS,
				Credential: Credential{Type: IAM, IAMEndpoint: "http://169.254.169.254"},
			},
			wantJSON: `{"extfs":{"cloud_provider":"aws","iam_endpoint":"http://169.254.169.254","use_iam":"true","use_ssl":"false"}}`,
		},
		{
			name: "GCPIAM",
			cfg: Config{
				Provider:   cfg.ProviderGCP,
				Region:     "us-west1",
				UseSSL:     true,
				Credential: Credential{Type: IAM},
			},
			wantJSON: `{"extfs":{"cloud_provider":"gcp","region":"us-west1","use_iam":"true","use_ssl":"true"}}`,
		},
		{
			name: "GCPNativeServiceAccount",
			cfg: Config{
				Provider:   cfg.ProviderGCPNative,
				Credential: Credential{Type: GCPCredJSON, GCPCredJSON: saPath},
			},
			wantJSON: `{"extfs":{"cloud_provider":"gcpnative","credential_json":"{\"type\":\"service_account\",\"project_id\":\"snapshot-project\"}","use_ssl":"false"}}`,
		},
		{
			name:    "InvalidGCPCredentialJSON",
			cfg:     Config{Provider: cfg.ProviderGCPNative, Credential: Credential{Type: GCPCredJSON, GCPCredJSON: invalidSA}},
			wantErr: "valid GCP credential JSON",
		},
		{
			name: "AzureCarriesTheSourceSAS",
			cfg: Config{
				Provider:   cfg.ProviderAzure,
				SourceSAS:  "sv=2024-08-04&sig=abc",
				Credential: Credential{Type: Static, AK: "backup-account", SK: "backup-key"},
			},
			wantJSON: `{"extfs":{"cloud_provider":"azure","access_key_id":"backup-account","access_key_value":"backup-key","source_sas_token":"sv=2024-08-04&sig=abc","use_ssl":"false"}}`,
		},
		{
			// extfs has no session token field.
			name:    "RejectsSessionToken",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: Static, AK: "ak", SK: "sk", Token: "token"}},
			wantErr: "session token",
		},
		{
			name:    "RejectsMissingAK",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: Static, SK: "sk"}},
			wantErr: "requires both access key ID and secret access key",
		},
		{
			name:    "RejectsMissingSK",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: Static, AK: "ak"}},
			wantErr: "requires both access key ID and secret access key",
		},
		{
			name:    "RejectsWhitespaceCredentials",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: Static, AK: "  ", SK: "\t"}},
			wantErr: "requires both access key ID and secret access key",
		},
		{
			name:    "RejectsEmptyStaticCredentials",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: Static}},
			wantErr: "requires both access key ID and secret access key",
		},
		{
			name:    "RejectsUnsupportedCredential",
			cfg:     Config{Provider: cfg.ProviderAWS, Credential: Credential{Type: AWSCredProvider}},
			wantErr: "cannot carry",
		},
		{
			name: "RejectsSourceSASOutsideAzure",
			cfg: Config{
				Provider:   cfg.ProviderAWS,
				SourceSAS:  "sv=2024-08-04&sig=abc",
				Credential: Credential{Type: Static, AK: "ak", SK: "sk"},
			},
			wantErr: "source sas",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec, err := SnapshotExternalSpec(tt.cfg)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.JSONEq(t, tt.wantJSON, spec)
		})
	}
}

func TestSnapshotSameService(t *testing.T) {
	tests := []struct {
		name string
		a    Config
		b    Config
		want bool
	}{
		{
			// Buckets and credentials are not part of the identity: one backend
			// serves both sides, and the copy stays inside it.
			name: "SameBackend",
			a:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "backup-bucket"},
			want: true,
		},
		{
			// One cloud service spans its regions and endpoints, so a
			// cross-region copy is still server-side.
			name: "SameCloudAcrossRegions",
			a:    Config{Provider: cfg.ProviderAWS, Region: "us-east-1", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderAWS, Region: "us-west-2", Bucket: "backup-bucket"},
			want: true,
		},
		{
			// s3 and aws spell the same provider family in the extfs.
			name: "S3AndAWSAreOneFamily",
			a:    Config{Provider: cfg.ProviderAWS, Region: "us-east-1", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderS3, Region: "us-east-1", Bucket: "backup-bucket"},
			want: true,
		},
		{
			// The cross-account Azure copy exists, authorized by the source SAS.
			name: "AzureAcrossAccounts",
			a: Config{Provider: cfg.ProviderAzure, Endpoint: "core.windows.net", Bucket: "milvus-bucket",
				Credential: Credential{AzureAccountName: "milvus-account"}},
			b: Config{Provider: cfg.ProviderAzure, Endpoint: "core.windows.net", Bucket: "backup-bucket",
				Credential: Credential{AzureAccountName: "backup-account"}},
			want: true,
		},
		{
			name: "CrossProvider",
			a:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio:9000", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderAWS, Region: "us-west-2", Bucket: "backup-bucket"},
			want: false,
		},
		{
			// gcp is the S3-compatible gateway and gcpnative the native client:
			// two chunk managers upstream, not one service.
			name: "GCPAndGCPNative",
			a:    Config{Provider: cfg.ProviderGCP, Endpoint: "storage.googleapis.com", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderGCPNative, Bucket: "backup-bucket"},
			want: false,
		},
		{
			// Two self-hosted endpoints are two services, even under one
			// provider string.
			name: "MinioAcrossEndpoints",
			a:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio-a:9000", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio-b:9000", Bucket: "backup-bucket"},
			want: false,
		},
		{
			// The copy is addressed as Milvus connects, so a shared Milvus-view
			// endpoint makes one service out of two milvus-backup views.
			name: "MinioOneMilvusView",
			a:    Config{Provider: cfg.ProviderMinio, Endpoint: "minio-a:9000", Bucket: "milvus-bucket"},
			b: Config{Provider: cfg.ProviderMinio, Endpoint: "minio-b:9000", MilvusEndpoint: "minio-a:9000",
				Bucket: "backup-bucket"},
			want: true,
		},
		{
			// Local storage has no snapshot support at all; that error is
			// raised where the uri is built.
			name: "UnsupportedProvider",
			a:    Config{Provider: cfg.ProviderLocal, Endpoint: "/tmp/milvus", Bucket: "milvus-bucket"},
			b:    Config{Provider: cfg.ProviderLocal, Endpoint: "/tmp/backup", Bucket: "backup-bucket"},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, SnapshotSameService(tt.a, tt.b))
			// The relation is symmetric: the export and the restore direction
			// ask the same question.
			assert.Equal(t, tt.want, SnapshotSameService(tt.b, tt.a))
		})
	}
}
