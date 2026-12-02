package migrate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
)

// writeTempV1 writes content to a temp file and returns its path.
func writeTempV1(t *testing.T, content string) string {
	t.Helper()

	p := filepath.Join(t.TempDir(), "backup.yaml")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))

	return p
}

// v1Source writes content to a temp file and reads it as a source, so a test
// starts from the same flattened key map the application would.
func v1Source(t *testing.T, content string) *param.Source {
	t.Helper()

	src, err := param.NewSource(writeTempV1(t, content), nil)
	require.NoError(t, err)

	return src
}

// migrateRun runs Migrate and requires the translation itself to succeed;
// report.Err still carries the validation problems the output has.
func migrateRun(t *testing.T, src *param.Source) (*cfg.Config, *Report) {
	t.Helper()

	out, report, err := Migrate(src)
	require.NoError(t, err)

	return out, report
}

func TestMigrate_RenamedKeys(t *testing.T) {
	src := v1Source(t, `
milvus:
  address: milvus-proxy
  port: 19531
  user: root
  rpcChannelName: my-replicate
  etcd:
    endpoints: etcd-0:2379,etcd-1:2379
    rootPath: my-root
http:
  debugMode: true
  swaggerBasePath: /backup
cloud:
  address: https://api.example.com
log:
  file:
    filename: /var/log/backup.log
    maxSize: 100
backup:
  gcPause:
    enable: false
    address: http://datacoord:9091
  parallelism:
    backupCollection: 8
    backupSegment: 512
    restoreCollection: 3
    importJob: 64
    copydata: 32
`)

	out, _ := migrateRun(t, src)

	assert.Equal(t, "milvus-proxy", out.Milvus.Grpc.Address.Val)
	assert.Equal(t, 19531, out.Milvus.Grpc.Port.Val)
	assert.Equal(t, "root", out.Milvus.User.Val)
	assert.Equal(t, "my-replicate", out.Milvus.Replicate.RPCChannelName.Val)
	assert.Equal(t, []string{"etcd-0:2379", "etcd-1:2379"}, out.Milvus.Etcd.Endpoints.Val)
	assert.Equal(t, "my-root", out.Milvus.Etcd.RootPath.Val)

	assert.True(t, out.Server.DebugMode.Val)
	assert.Equal(t, "/backup", out.Server.SwaggerBasePath.Val)
	assert.Equal(t, "https://api.example.com", out.Cloud.Endpoint.Val)
	assert.Equal(t, "/var/log/backup.log", out.Log.File.Path.Val)
	assert.Equal(t, 100, out.Log.File.MaxSizeMiB.Val)

	// backup.gcPause.address is a management endpoint, not a GC-only knob.
	assert.Equal(t, "http://datacoord:9091", out.Milvus.Management.Endpoint.Val)
	assert.False(t, out.Backup.PauseGC.Val)

	assert.Equal(t, 8, out.Backup.Concurrency.Collections.Val)
	assert.Equal(t, 512, out.Backup.Concurrency.Segments.Val)
	assert.Equal(t, 3, out.Restore.Concurrency.Collections.Val)
	assert.Equal(t, 64, out.Restore.Concurrency.ImportJobs.Val)
	assert.Equal(t, 32, out.Transfer.Concurrency.Val)
}

// The source a value came from survives translation: a file key reports the
// v1 spelling it was read from, under the v1 config source kind.
func TestMigrate_ProvenanceKeepsV1Spelling(t *testing.T) {
	out, _ := migrateRun(t, v1Source(t, "milvus:\n  address: milvus-proxy\n"))

	assert.Equal(t, param.SourceV1ConfigFile, out.Milvus.Grpc.Address.Used.Kind)
	assert.Equal(t, "milvus.address", out.Milvus.Grpc.Address.Used.Key)
}

func TestMigrate_TLSMode(t *testing.T) {
	t.Run("Disabled", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "milvus:\n  tlsMode: 0\n"))
		assert.Equal(t, cfg.TLSDisabled, out.Milvus.Grpc.TLSMode.Val)
	})

	t.Run("Server", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "milvus:\n  tlsMode: 1\n"))
		assert.Equal(t, cfg.TLSServer, out.Milvus.Grpc.TLSMode.Val)
	})

	t.Run("Mutual", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "milvus:\n  tlsMode: 2\n  mtlsCertPath: /c.pem\n  mtlsKeyPath: /c.key\n"))
		assert.Equal(t, cfg.TLSMutual, out.Milvus.Grpc.TLSMode.Val)
	})

	// v1 silently downgraded mutual TLS to server TLS without a key pair. v2
	// rejects it, so the migrator settles the downgrade and warns.
	t.Run("MutualWithoutKeyPairDowngrades", func(t *testing.T) {
		out, report := migrateRun(t, v1Source(t, "milvus:\n  tlsMode: 2\n"))
		assert.Equal(t, cfg.TLSServer, out.Milvus.Grpc.TLSMode.Val)
		assert.NoError(t, report.Err())
		require.Len(t, report.Warnings, 1)
		assert.Contains(t, report.Warnings[0], "mutual")
	})
}

func TestMigrate_StorageProviderAlias(t *testing.T) {
	t.Run("Aliyun", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "minio:\n  storageType: ali\n"))
		assert.Equal(t, cfg.ProviderAliyun, out.Milvus.Storage.Provider.Val)
	})

	t.Run("Tencent", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "minio:\n  storageType: tc\n"))
		assert.Equal(t, cfg.ProviderTencent, out.Milvus.Storage.Provider.Val)
	})
}

// v1 declared three keys for one provider setting; the first one present in
// declaration order wins, not map iteration.
func TestMigrate_StorageProviderPrecedence(t *testing.T) {
	out, _ := migrateRun(t, v1Source(t, "storage:\n  storageType: s3\nminio:\n  storageType: azure\n  cloudProvider: aws\n"))
	assert.Equal(t, cfg.ProviderS3, out.Milvus.Storage.Provider.Val)

	out, _ = migrateRun(t, v1Source(t, "minio:\n  storageType: azure\n  cloudProvider: aws\n"))
	assert.Equal(t, cfg.ProviderAzure, out.Milvus.Storage.Provider.Val)
}

func TestMigrate_StorageAuth(t *testing.T) {
	t.Run("Static", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: s3
  accessKeyID: ak
  secretAccessKey: sk
  token: tok
`))
		s := out.Milvus.Storage
		assert.Equal(t, cfg.AuthStatic, s.Auth.Type.Val)
		assert.Equal(t, "ak", s.Auth.AccessKeyID.Val)
		assert.Equal(t, "sk", s.Auth.SecretAccessKey.Val)
		assert.Equal(t, "tok", s.Auth.SessionToken.Val)
	})

	// v1 overloaded accessKeyID as the Azure account name and secretAccessKey
	// as the account key.
	t.Run("Azure", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: azure
  accessKeyID: myaccount
  secretAccessKey: mykey
  bucketName: mycontainer
`))
		s := out.Milvus.Storage
		assert.Equal(t, cfg.ProviderAzure, s.Provider.Val)
		assert.Equal(t, "myaccount", s.AccountName.Val)
		assert.Equal(t, "mycontainer", s.BucketName.Val)
		assert.Equal(t, cfg.AuthSharedKey, s.Auth.Type.Val)
		assert.Equal(t, "mykey", s.Auth.AccountKey.Val)
	})

	// v1's useIAM for Azure meant DefaultAzureCredential (managed identity /
	// workload identity): the account name is still carried to build the blob
	// URL, but no account key exists to migrate.
	t.Run("AzureUseIAM", func(t *testing.T) {
		out, report := migrateRun(t, v1Source(t, `
minio:
  storageType: azure
  useIAM: true
  accessKeyID: myaccount
  bucketName: mycontainer
  backupAccessKeyID: backupaccount
  backupBucketName: backups
`))
		assert.NoError(t, report.Err())
		s := out.Milvus.Storage
		assert.Equal(t, cfg.ProviderAzure, s.Provider.Val)
		assert.Equal(t, "myaccount", s.AccountName.Val)
		assert.Equal(t, cfg.AuthDefault, s.Auth.Type.Val)
		assert.Equal(t, "", s.Auth.AccountKey.Val)
		// The backup side inherits useIAM from the primary in v1, so it must land
		// on default too rather than demand an account key.
		assert.Equal(t, cfg.AuthDefault, out.Backup.Storage.Auth.Type.Val)
		assert.Equal(t, "backupaccount", out.Backup.Storage.AccountName.Val)
	})

	t.Run("GCPNative", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: gcpnative
  gcpCredentialJSON: /creds.json
`))
		s := out.Milvus.Storage
		assert.Equal(t, cfg.AuthServiceAccount, s.Auth.Type.Val)
		assert.Equal(t, "/creds.json", s.Auth.CredentialsFile.Val)
	})

	t.Run("IAM", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: aws
  useIAM: true
  iamEndpoint: http://iam.local
`))
		s := out.Milvus.Storage
		assert.Equal(t, cfg.AuthIAM, s.Auth.Type.Val)
		assert.Equal(t, "http://iam.local", s.Auth.Endpoint.Val)
	})
}

// A backup destination that only names what differs still describes a complete
// backend, since v1 inherited the rest from the Milvus storage.
func TestMigrate_BackupStorageInheritance(t *testing.T) {
	out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: s3
  address: s3.amazonaws.com
  port: 443
  useSSL: true
  accessKeyID: ak
  secretAccessKey: sk
  backupBucketName: backup-bucket
`))

	assert.Equal(t, cfg.ProviderS3, out.Backup.Storage.Provider.Val)
	assert.Equal(t, "s3.amazonaws.com", out.Backup.Storage.Address.Val)
	assert.True(t, out.Backup.Storage.UseSSL.Val)
	assert.Equal(t, "ak", out.Backup.Storage.Auth.AccessKeyID.Val)
	assert.Equal(t, "backup-bucket", out.Backup.Storage.BucketName.Val)
}

// A backup side that opts out of the Milvus side's IAM must get an explicit
// auth.type=static: v2 would otherwise inherit iam from the Milvus side,
// where v1 read the backup side as static.
func TestMigrate_BackupAuthDoesNotInheritAcrossProviders(t *testing.T) {
	out, _ := migrateRun(t, v1Source(t, `
minio:
  storageType: aws
  useIAM: true
  iamEndpoint: http://iam.local
  backupStorageType: s3
  backupUseIAM: false
  backupAccessKeyID: ak
  backupSecretAccessKey: sk
`))

	assert.Equal(t, cfg.AuthIAM, out.Milvus.Storage.Auth.Type.Val)
	assert.Equal(t, cfg.AuthStatic, out.Backup.Storage.Auth.Type.Val)
	assert.Equal(t, "ak", out.Backup.Storage.Auth.AccessKeyID.Val)
	// The endpoint rides along through v2's standard backup-side inheritance,
	// which the retired translate path bypassed; a static-auth client never
	// reads it, so the inherited value is inert.
	assert.Equal(t, "http://iam.local", out.Backup.Storage.Auth.Endpoint.Val)
}

func TestMigrate_CrossStorage(t *testing.T) {
	t.Run("TrueStreams", func(t *testing.T) {
		out, _ := migrateRun(t, v1Source(t, "minio:\n  crossStorage: true\n"))
		assert.Equal(t, cfg.TransferStreaming, out.Transfer.Mode.Val)
	})

	// The behavior change only matters when the two backends differ.
	t.Run("WarnsOnlyWhenBackendsDiffer", func(t *testing.T) {
		same, report := migrateRun(t, v1Source(t, "minio:\n  crossStorage: false\n"))
		assert.Empty(t, report.Warnings)
		assert.Equal(t, cfg.TransferAuto, same.Transfer.Mode.Val)

		_, report = migrateRun(t, v1Source(t, `
minio:
  crossStorage: false
  address: milvus-minio
  backupAddress: backup-s3
`))
		require.Len(t, report.Warnings, 1)
		assert.Contains(t, report.Warnings[0], "crossStorage")
	})
}

// A v2-spelled override can set transfer.mode=auto on a v1 config whose
// crossStorage said streaming: the divergence warning must not blame a
// crossStorage=false mapping that never happened.
func TestMigrate_CrossStorageOverrideDoesNotWarn(t *testing.T) {
	src, err := param.NewSource(writeTempV1(t, `
minio:
  crossStorage: true
  address: milvus-minio
  backupAddress: backup-s3
`), map[string]string{"transfer.mode": cfg.TransferAuto})
	require.NoError(t, err)

	out, report := migrateRun(t, src)

	assert.Equal(t, cfg.TransferAuto, out.Transfer.Mode.Val)
	assert.Empty(t, report.Warnings)
}

func TestMigrate_DroppedHTTPEnabled(t *testing.T) {
	_, report := migrateRun(t, v1Source(t, "http:\n  enabled: false\n"))
	require.Len(t, report.Warnings, 1)
	assert.Contains(t, report.Warnings[0], "http.enabled")
}

// A secret kept in a v1 environment variable is not written into the file: the
// v2 field stays at its default and the report names the v2 variable to set.
func TestMigrate_EnvSecretDeferred(t *testing.T) {
	t.Setenv("MINIO_SECRET_KEY", "supersecret")

	out, report := migrateRun(t, v1Source(t, "minio:\n  storageType: s3\n  accessKeyID: ak\n"))

	assert.NotEqual(t, "supersecret", out.Milvus.Storage.Auth.SecretAccessKey.Val)
	assert.Contains(t, report.Comments["milvus.storage.auth.secretaccesskey"], "MILVUS_STORAGE_AUTH_SECRET_ACCESS_KEY")
	assert.NoError(t, report.Err()) // the empty required secret is expected, not an error

	assert.Contains(t, strings.Join(report.Warnings, "\n"), "MILVUS_STORAGE_AUTH_SECRET_ACCESS_KEY")
}

// A non-secret v1 environment variable is baked into the migrated file: the
// file is what the operator keeps, and the v1 variable will not be read again.
func TestMigrate_EnvValueBakedIntoFile(t *testing.T) {
	t.Setenv("MINIO_ADDRESS", "env-minio")

	out, _ := migrateRun(t, v1Source(t, "minio:\n  bucketName: b\n"))

	assert.Equal(t, "env-minio", out.Milvus.Storage.Address.Val)
}

// The backup storage secret inherits the primary secret in v1. When the primary
// came from an environment variable, the inherited backup secret must not be
// written into the file either.
func TestMigrate_InheritedEnvSecretNotLeaked(t *testing.T) {
	t.Setenv("MINIO_SECRET_KEY", "supersecret")

	out, report := migrateRun(t, v1Source(t, `
minio:
  storageType: s3
  accessKeyID: ak
  backupBucketName: backups
`))

	assert.NotEqual(t, "supersecret", out.Milvus.Storage.Auth.SecretAccessKey.Val)
	assert.NotEqual(t, "supersecret", out.Backup.Storage.Auth.SecretAccessKey.Val)
	assert.Contains(t, report.Comments["backup.storage.auth.secretaccesskey"], "BACKUP_STORAGE_AUTH_SECRET_ACCESS_KEY")
}

func TestMigrate_LegacyEnvReport(t *testing.T) {
	// A v1 variable that named a credential is answered with the v2 variable,
	// and one that named anything else with the config key that replaced it,
	// since v2 keeps environment variables for credentials only.
	t.Run("Credential", func(t *testing.T) {
		t.Setenv("MINIO_SECRET_KEY", "sk")

		_, report := migrateRun(t, v1Source(t, "milvus:\n  user: root\n"))

		require.Len(t, report.EnvRenames, 1)
		assert.Equal(t, "MINIO_SECRET_KEY", report.EnvRenames[0].From)
		assert.Contains(t, report.EnvRenames[0].To, "MILVUS_STORAGE_AUTH_SECRET_ACCESS_KEY")
	})

	t.Run("NotACredential", func(t *testing.T) {
		t.Setenv("MILVUS_ADDRESS", "milvus-proxy")

		_, report := migrateRun(t, v1Source(t, "milvus:\n  user: root\n"))

		require.Len(t, report.EnvRenames, 1)
		assert.Equal(t, "MILVUS_ADDRESS", report.EnvRenames[0].From)
		assert.Contains(t, report.EnvRenames[0].To, "milvus.grpc.address config key")
	})
}

// v1 ignored keys it did not know; the translation says which ones it drops
// instead of staying silent.
func TestMigrate_UnknownKeyWarned(t *testing.T) {
	_, report := migrateRun(t, v1Source(t, "minio:\n  address: m\n  notAKey: true\n"))

	require.Len(t, report.Warnings, 1)
	assert.Contains(t, report.Warnings[0], "notakey")
}

// v1 declared the credential keys whichever auth type a deployment used. A key
// that does not apply to the settled type is ignored silently, the way v1
// ignored it, not reported as a key v1 never knew.
func TestMigrate_InapplicableCredentialNotUnknown(t *testing.T) {
	_, report := migrateRun(t, v1Source(t, `
minio:
  storageType: aws
  useIAM: true
  accessKeyID: ak
  secretAccessKey: sk
`))

	assert.Empty(t, report.Warnings)
}

// Migrating then rendering must produce a file the v2 loader accepts.
func TestMigrate_RendersLoadableV2(t *testing.T) {
	out, report := migrateRun(t, v1Source(t, `
minio:
  storageType: s3
  address: s3.amazonaws.com
  port: 443
  useSSL: true
  accessKeyID: ak
  secretAccessKey: sk
`))
	require.NoError(t, report.Err())

	data, err := cfg.Render(out, report.Comments)
	require.NoError(t, err)

	p := filepath.Join(t.TempDir(), "v2.yaml")
	require.NoError(t, os.WriteFile(p, data, 0o600))

	loaded, err := cfg.Load(p, nil)
	require.NoError(t, err)
	assert.Equal(t, cfg.ProviderS3, loaded.Milvus.Storage.Provider.Val)
	assert.Equal(t, "ak", loaded.Milvus.Storage.Auth.AccessKeyID.Val)
}
