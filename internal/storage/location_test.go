package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func TestFormatLocation(t *testing.T) {
	cases := []struct {
		name   string
		conf   Config
		prefix string
		want   string
	}{
		{
			name:   "S3",
			conf:   Config{Provider: cfg.ProviderS3, Bucket: "my-bucket"},
			prefix: "backup/b1/",
			want:   "s3://my-bucket/backup/b1/",
		},
		{
			name:   "AWS",
			conf:   Config{Provider: cfg.ProviderAWS, Bucket: "my-bucket"},
			prefix: "/backup/b1/",
			want:   "s3://my-bucket/backup/b1/",
		},
		{
			name:   "GCP",
			conf:   Config{Provider: cfg.ProviderGCP, Bucket: "my-bucket"},
			prefix: "backup/b1/",
			want:   "gs://my-bucket/backup/b1/",
		},
		{
			name:   "GCPNative",
			conf:   Config{Provider: cfg.ProviderGCPNative, Bucket: "my-bucket"},
			prefix: "backup/b1/",
			want:   "gs://my-bucket/backup/b1/",
		},
		{
			name: "AzureWithAccount",
			conf: Config{
				Provider:   cfg.ProviderAzure,
				Bucket:     "my-container",
				Credential: Credential{AzureAccountName: "myacct"},
			},
			prefix: "backup/b1/",
			want:   "azure://myacct/my-container/backup/b1/",
		},
		{
			name:   "AzureWithoutAccount",
			conf:   Config{Provider: cfg.ProviderAzure, Bucket: "my-container"},
			prefix: "backup/b1/",
			want:   "azure://my-container/backup/b1/",
		},
		{
			name:   "MinioWithEndpoint",
			conf:   Config{Provider: cfg.ProviderMinio, Endpoint: "http://minio:9000", Bucket: "a-bucket"},
			prefix: "backup/b1/",
			want:   "minio://minio:9000/a-bucket/backup/b1/",
		},
		{
			name:   "MinioWithoutEndpoint",
			conf:   Config{Provider: cfg.ProviderMinio, Bucket: "a-bucket"},
			prefix: "backup/b1/",
			want:   "minio://a-bucket/backup/b1/",
		},
		{
			name:   "Aliyun",
			conf:   Config{Provider: cfg.ProviderAliyun, Bucket: "oss-bucket"},
			prefix: "backup/b1/",
			want:   "aliyun://oss-bucket/backup/b1/",
		},
		{
			name:   "LocalReturnsRawPath",
			conf:   Config{Provider: cfg.ProviderLocal, Bucket: "ignored"},
			prefix: "/var/lib/milvus-backup/b1/",
			want:   "/var/lib/milvus-backup/b1/",
		},
		{
			name:   "EmptyProviderOrBucketFallsBackToPrefix",
			conf:   Config{Provider: cfg.ProviderS3},
			prefix: "backup/b1/",
			want:   "backup/b1/",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, FormatLocation(tc.conf, tc.prefix))
		})
	}

	t.Run("NilClientReturnsPrefix", func(t *testing.T) {
		assert.Equal(t, "backup/b1/", Location(nil, "backup/b1/"))
	})
}
