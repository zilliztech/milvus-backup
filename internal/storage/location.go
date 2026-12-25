package storage

import (
	"fmt"
	"strings"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

// Location formats prefix together with cli's storage backend and bucket for
// human-readable plan output (for example, "s3://my-bucket/backup/b1/").
// It returns prefix as-is when cli is nil, local, or has no bucket configured.
func Location(cli Client, prefix string) string {
	if cli == nil {
		return prefix
	}
	return FormatLocation(cli.Config(), prefix)
}

// FormatLocation formats prefix using conf's storage provider and bucket for
// human-readable plan output.
func FormatLocation(conf Config, prefix string) string {
	if conf.Provider == "" || conf.Provider == cfg.ProviderLocal || conf.Bucket == "" {
		return prefix
	}

	key := strings.TrimPrefix(prefix, "/")
	switch conf.Provider {
	case cfg.ProviderS3, cfg.ProviderAWS:
		return fmt.Sprintf("s3://%s/%s", conf.Bucket, key)
	case cfg.ProviderGCP, cfg.ProviderGCPNative:
		return fmt.Sprintf("gs://%s/%s", conf.Bucket, key)
	case cfg.ProviderAzure:
		if conf.Credential.AzureAccountName != "" {
			return fmt.Sprintf("azure://%s/%s/%s", conf.Credential.AzureAccountName, conf.Bucket, key)
		}
		return fmt.Sprintf("azure://%s/%s", conf.Bucket, key)
	case cfg.ProviderMinio:
		if host := endpointHost(conf.Endpoint); host != "" {
			return fmt.Sprintf("minio://%s/%s/%s", host, conf.Bucket, key)
		}
		return fmt.Sprintf("minio://%s/%s", conf.Bucket, key)
	default:
		return fmt.Sprintf("%s://%s/%s", conf.Provider, conf.Bucket, key)
	}
}
