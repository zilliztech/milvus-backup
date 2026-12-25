package cfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg/param"
)

// writeYAML writes content to a temp file and returns its path. header is
// prepended so a test only has to spell the section it cares about.
func writeYAML(t *testing.T, content string) string {
	t.Helper()

	p := filepath.Join(t.TempDir(), "backup.yaml")
	require.NoError(t, os.WriteFile(p, []byte("configVersion: v2\n"+content), 0o600))

	return p
}

func TestLoad_Defaults(t *testing.T) {
	c, err := Load("", nil)
	require.NoError(t, err)

	assert.Equal(t, "localhost", c.Milvus.Grpc.Address.Val)
	assert.Equal(t, 19530, c.Milvus.Grpc.Port.Val)
	assert.Empty(t, c.Milvus.Rest.Endpoint.Val)
	assert.Equal(t, "http://localhost:9091", c.Milvus.Management.Endpoint.Val)
	assert.Equal(t, []string{"localhost:2379"}, c.Milvus.Etcd.Endpoints.Val)

	assert.Equal(t, ProviderMinio, c.Milvus.Storage.Provider.Val)
	assert.Equal(t, AuthStatic, c.Milvus.Storage.Auth.Type.Val)
	assert.Equal(t, "files", c.Milvus.Storage.RootPath.Val)

	assert.True(t, c.Backup.PauseGC.Val)
	assert.Equal(t, 256, c.Restore.MaxSegmentsPerImportJob.Val)
	assert.Equal(t, TransferAuto, c.Transfer.Mode.Val)
	assert.Equal(t, int64(500), c.Transfer.MultipartCopyThresholdMiB.Val)
}

func TestLoad_CompleteFile(t *testing.T) {
	c, err := Load(filepath.Join("testdata", "complete.yaml"), nil)
	require.NoError(t, err)

	assert.Equal(t, "debug", c.Log.Level.Val)
	assert.Equal(t, "/var/log/backup.log", c.Log.File.Path.Val)
	assert.Equal(t, 100, c.Log.File.MaxSizeMiB.Val)

	assert.True(t, c.Server.DebugMode.Val)
	assert.Equal(t, "/backup", c.Server.SwaggerBasePath.Val)

	assert.Equal(t, "milvus-proxy", c.Milvus.Grpc.Address.Val)
	assert.Equal(t, 19531, c.Milvus.Grpc.Port.Val)
	assert.Equal(t, TLSMutual, c.Milvus.Grpc.TLSMode.Val)
	assert.Equal(t, "https://milvus-rest.example.com", c.Milvus.Rest.Endpoint.Val)
	assert.Equal(t, "http://milvus-datacoord:9091", c.Milvus.Management.Endpoint.Val)
	assert.Equal(t, []string{"etcd-0:2379", "etcd-1:2379"}, c.Milvus.Etcd.Endpoints.Val)

	assert.Equal(t, ProviderS3, c.Milvus.Storage.Provider.Val)
	assert.Equal(t, "milvus-bucket", c.Milvus.Storage.BucketName.Val)
	assert.Equal(t, "milvus-ak", c.Milvus.Storage.Auth.AccessKeyID.Val)

	assert.Equal(t, 8, c.Backup.Concurrency.Collections.Val)
	assert.False(t, c.Backup.PauseGC.Val)
	assert.Equal(t, 3, c.Restore.Concurrency.Collections.Val)
	assert.Equal(t, 128, c.Restore.MaxSegmentsPerImportJob.Val)
	assert.True(t, c.Restore.KeepTempFiles.Val)
	assert.Equal(t, TransferStreaming, c.Transfer.Mode.Val)
	assert.Equal(t, "an-api-key", c.Cloud.APIKey.Val)
}

// The backup destination is usually the backend Milvus already uses, so a
// config that only names what differs still describes a complete backend.
func TestLoad_BackupStorageInheritsMilvusStorage(t *testing.T) {
	c, err := Load(filepath.Join("testdata", "complete.yaml"), nil)
	require.NoError(t, err)

	assert.Equal(t, ProviderS3, c.Backup.Storage.Provider.Val)
	assert.Equal(t, "s3.us-west-2.amazonaws.com", c.Backup.Storage.Address.Val)
	assert.Equal(t, 443, c.Backup.Storage.Port.Val)
	assert.Equal(t, "us-west-2", c.Backup.Storage.Region.Val)
	assert.True(t, c.Backup.Storage.UseSSL.Val)
	assert.Equal(t, "milvus-ak", c.Backup.Storage.Auth.AccessKeyID.Val)

	// Explicitly set fields win over the inherited ones.
	assert.Equal(t, "backup-bucket", c.Backup.Storage.BucketName.Val)

	// The root path is never inherited: backup data does not belong under the
	// Milvus root path.
	t.Run("RootPathIsNotInherited", func(t *testing.T) {
		c, err := Load(writeYAML(t, "milvus:\n  storage:\n    rootPath: milvus-files\n"), nil)
		require.NoError(t, err)

		assert.Equal(t, "milvus-files", c.Milvus.Storage.RootPath.Val)
		assert.Equal(t, "backup", c.Backup.Storage.RootPath.Val)
	})
}

// The REST endpoint is configured independently of gRPC, but a deployment where
// one proxy serves both usually wants the same TLS settings, so an https REST
// endpoint starts from the gRPC ones and only names what differs.
func TestLoad_RestTLSInheritsGrpc(t *testing.T) {
	const serverTLS = "milvus:\n  grpc:\n    tlsMode: server\n    caCertPath: /grpc-ca.pem\n    serverName: grpc.internal\n"
	const mutualTLS = "milvus:\n  grpc:\n    tlsMode: mutual\n    caCertPath: /grpc-ca.pem\n    serverName: grpc.internal\n" +
		"    mtlsCertPath: /grpc-cert.pem\n    mtlsKeyPath: /grpc-key.pem\n"

	t.Run("DerivedEndpointInheritsServerTLS", func(t *testing.T) {
		c, err := Load(writeYAML(t, serverTLS), nil)
		require.NoError(t, err)

		assert.Equal(t, "/grpc-ca.pem", c.Milvus.Rest.CACertPath.Val)
		assert.Equal(t, "grpc.internal", c.Milvus.Rest.ServerName.Val)
		assert.Empty(t, c.Milvus.Rest.MTLSCertPath.Val)
		assert.Empty(t, c.Milvus.Rest.MTLSKeyPath.Val)
	})

	t.Run("DerivedEndpointInheritsMutualTLS", func(t *testing.T) {
		c, err := Load(writeYAML(t, mutualTLS), nil)
		require.NoError(t, err)

		assert.Equal(t, "/grpc-ca.pem", c.Milvus.Rest.CACertPath.Val)
		assert.Equal(t, "grpc.internal", c.Milvus.Rest.ServerName.Val)
		assert.Equal(t, "/grpc-cert.pem", c.Milvus.Rest.MTLSCertPath.Val)
		assert.Equal(t, "/grpc-key.pem", c.Milvus.Rest.MTLSKeyPath.Val)
	})

	// Only mutual TLS presents a client certificate on gRPC, so only mutual
	// hands the key pair on.
	t.Run("ServerTLSDoesNotInheritClientKeyPair", func(t *testing.T) {
		yaml := serverTLS + "    mtlsCertPath: /grpc-cert.pem\n    mtlsKeyPath: /grpc-key.pem\n"
		c, err := Load(writeYAML(t, yaml), nil)
		require.NoError(t, err)

		assert.Empty(t, c.Milvus.Rest.MTLSCertPath.Val)
		assert.Empty(t, c.Milvus.Rest.MTLSKeyPath.Val)
	})

	t.Run("ExplicitHTTPSEndpointInherits", func(t *testing.T) {
		c, err := Load(writeYAML(t, mutualTLS+"  rest:\n    endpoint: https://rest.example.com\n"), nil)
		require.NoError(t, err)

		assert.Equal(t, "/grpc-ca.pem", c.Milvus.Rest.CACertPath.Val)
		assert.Equal(t, "grpc.internal", c.Milvus.Rest.ServerName.Val)
		assert.Equal(t, "/grpc-cert.pem", c.Milvus.Rest.MTLSCertPath.Val)
	})

	t.Run("ExplicitValuesOverrideInheritedOnes", func(t *testing.T) {
		yaml := mutualTLS + "  rest:\n    endpoint: https://rest.example.com\n" +
			"    caCertPath: /rest-ca.pem\n    serverName: \"\"\n    mtlsCertPath: \"\"\n    mtlsKeyPath: \"\"\n"
		c, err := Load(writeYAML(t, yaml), nil)
		require.NoError(t, err)

		assert.Equal(t, "/rest-ca.pem", c.Milvus.Rest.CACertPath.Val)
		// An explicit empty value clears what would have been inherited.
		assert.Empty(t, c.Milvus.Rest.ServerName.Val)
		assert.Empty(t, c.Milvus.Rest.MTLSCertPath.Val)
		assert.Empty(t, c.Milvus.Rest.MTLSKeyPath.Val)
		// The gRPC side is untouched.
		assert.Equal(t, "/grpc-ca.pem", c.Milvus.Grpc.CACertPath.Val)
		assert.Equal(t, "grpc.internal", c.Milvus.Grpc.ServerName.Val)
	})

	t.Run("OverrideBeatsInheritedValue", func(t *testing.T) {
		c, err := Load(writeYAML(t, serverTLS), map[string]string{"milvus.rest.serverName": "rest.internal"})
		require.NoError(t, err)

		assert.Equal(t, "rest.internal", c.Milvus.Rest.ServerName.Val)
		assert.Equal(t, "/grpc-ca.pem", c.Milvus.Rest.CACertPath.Val)
	})

	// REST can sit behind an https proxy while gRPC is plaintext, and then it
	// has its own TLS settings and nothing to inherit.
	t.Run("HTTPSRestWithPlaintextGrpc", func(t *testing.T) {
		yaml := "milvus:\n  rest:\n    endpoint: https://rest.example.com\n    caCertPath: /rest-ca.pem\n" +
			"    mtlsCertPath: /rest-cert.pem\n    mtlsKeyPath: /rest-key.pem\n"
		c, err := Load(writeYAML(t, yaml), nil)
		require.NoError(t, err)

		assert.Equal(t, TLSDisabled, c.Milvus.Grpc.TLSMode.Val)
		assert.Equal(t, "/rest-ca.pem", c.Milvus.Rest.CACertPath.Val)
		assert.Equal(t, "/rest-cert.pem", c.Milvus.Rest.MTLSCertPath.Val)
		assert.Equal(t, "/rest-key.pem", c.Milvus.Rest.MTLSKeyPath.Val)
		assert.Empty(t, c.Milvus.Rest.ServerName.Val)
	})

	t.Run("PlaintextRestInheritsNothing", func(t *testing.T) {
		c, err := Load(writeYAML(t, serverTLS+"  rest:\n    endpoint: http://rest.example.com\n"), nil)
		require.NoError(t, err)

		assert.Empty(t, c.Milvus.Rest.CACertPath.Val)
		assert.Empty(t, c.Milvus.Rest.ServerName.Val)
	})
}

func TestLoad_Version(t *testing.T) {
	t.Run("Missing", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "backup.yaml")
		require.NoError(t, os.WriteFile(p, []byte("milvus:\n  user: root\n"), 0o600))

		_, err := Load(p, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "configVersion")
	})

	t.Run("V1", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "backup.yaml")
		require.NoError(t, os.WriteFile(p, []byte("configVersion: v1\n"), 0o600))

		_, err := Load(p, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), `only accepts "v2"`)
	})
}

// checkKeys warns about every unknown key but never fails the load, so the
// warnings are asserted on its return value rather than on an error.
func TestCheckKeys(t *testing.T) {
	cfg := New()

	warningsFor := func(t *testing.T, yaml string, overrides map[string]string) []string {
		t.Helper()

		var path string
		if yaml != "" {
			path = writeYAML(t, yaml)
		}
		src, err := param.NewSource(path, overrides)
		require.NoError(t, err)

		return checkKeys(cfg, src)
	}

	t.Run("Misspelled", func(t *testing.T) {
		w := warningsFor(t, "milvus:\n  grpc:\n    adress: localhost\n", nil) //nolint:misspell // the typo is what is under test
		require.Len(t, w, 1)
		assert.Contains(t, w[0], `unknown v2 config file key "milvus.grpc.adress"`)
		assert.Contains(t, w[0], "ignoring it")
	})

	t.Run("V1Key", func(t *testing.T) {
		w := warningsFor(t, "milvus:\n  address: localhost\n", nil)
		require.Len(t, w, 1)
		assert.Contains(t, w[0], `v1 config file key "milvus.address"`)
		assert.Contains(t, w[0], "milvus.grpc.address")
	})

	t.Run("RemovedV1Key", func(t *testing.T) {
		w := warningsFor(t, "http:\n  enabled: true\n", nil)
		require.Len(t, w, 1)
		assert.Contains(t, w[0], `"http.enabled" was removed in v2`)
	})

	t.Run("EveryUnknownKeyIsReported", func(t *testing.T) {
		w := warningsFor(t, "minio:\n  address: localhost\n  port: 9000\n", nil)
		joined := strings.Join(w, "\n")
		assert.Contains(t, joined, "milvus.storage.address")
		assert.Contains(t, joined, "milvus.storage.port")
	})

	// A v1 variable that configured something other than a credential is
	// answered with a config key: v2 has no environment variable to rename it to.
	t.Run("V1Override", func(t *testing.T) {
		w := warningsFor(t, "", map[string]string{"MILVUS_ADDRESS": "localhost"})
		require.Len(t, w, 1)
		assert.Contains(t, w[0], `v1 --set key "MILVUS_ADDRESS"`)
		assert.Contains(t, w[0], "milvus.grpc.address")
	})

	t.Run("V1CredentialOverride", func(t *testing.T) {
		w := warningsFor(t, "", map[string]string{"MINIO_SECRET_KEY": "sk"})
		require.Len(t, w, 1)
		assert.Contains(t, w[0], "MILVUS_STORAGE_AUTH_SECRET_ACCESS_KEY")
	})

	t.Run("UnknownOverride", func(t *testing.T) {
		w := warningsFor(t, "", map[string]string{"milvus.grpc.hostname": "localhost"})
		require.Len(t, w, 1)
		assert.Contains(t, w[0], `unknown v2 --set key "milvus.grpc.hostname"`)
	})
}

// An unknown key is warned about and then ignored, so loading succeeds and the
// affected field keeps its default rather than the stray value.
func TestLoad_UnknownKeysAreIgnored(t *testing.T) {
	t.Run("MisspelledConfigKey", func(t *testing.T) {
		c, err := Load(writeYAML(t, "milvus:\n  grpc:\n    adress: 10.0.0.1\n"), nil) //nolint:misspell // the typo is what is under test
		require.NoError(t, err)
		assert.Equal(t, "localhost", c.Milvus.Grpc.Address.Val)
	})

	t.Run("V1Override", func(t *testing.T) {
		c, err := Load("", map[string]string{"MILVUS_ADDRESS": "10.0.0.1"})
		require.NoError(t, err)
		assert.Equal(t, "localhost", c.Milvus.Grpc.Address.Val)
	})
}

// Precedence is exercised on a credential, since those are the only parameters
// an environment variable can reach.
func TestLoad_Precedence(t *testing.T) {
	p := writeYAML(t, "milvus:\n  user: fromfile\n")

	t.Run("ConfigFile", func(t *testing.T) {
		c, err := Load(p, nil)
		require.NoError(t, err)
		assert.Equal(t, "fromfile", c.Milvus.User.Val)
	})

	t.Run("EnvOverridesConfigFile", func(t *testing.T) {
		t.Setenv("MILVUS_USER", "fromenv")

		c, err := Load(p, nil)
		require.NoError(t, err)
		assert.Equal(t, "fromenv", c.Milvus.User.Val)
	})

	t.Run("OverrideOverridesEnv", func(t *testing.T) {
		t.Setenv("MILVUS_USER", "fromenv")

		c, err := Load(p, map[string]string{"MILVUS_USER": "fromset"})
		require.NoError(t, err)
		assert.Equal(t, "fromset", c.Milvus.User.Val)
	})

	t.Run("OverrideByConfigKey", func(t *testing.T) {
		c, err := Load(p, map[string]string{"milvus.user": "frombykey"})
		require.NoError(t, err)
		assert.Equal(t, "frombykey", c.Milvus.User.Val)
	})

	// A v1 environment variable is not an alias: it names nothing in v2.
	t.Run("V1EnvIsIgnored", func(t *testing.T) {
		t.Setenv("MILVUS_PORT", "23456")

		c, err := Load(writeYAML(t, "milvus:\n  grpc:\n    port: 12345\n"), nil)
		require.NoError(t, err)
		assert.Equal(t, 12345, c.Milvus.Grpc.Port.Val)
	})
}

// Everything that is not a credential is named by its config key alone, so an
// environment variable spelled after it is inert — including the Kubernetes
// service variables whose names collide with a connection parameter.
func TestLoad_EnvIsCredentialsOnly(t *testing.T) {
	p := writeYAML(t, "milvus:\n  grpc:\n    port: 12345\n")

	t.Run("ConnectionEnvIsIgnored", func(t *testing.T) {
		t.Setenv("MILVUS_GRPC_PORT", "tcp://10.0.0.1:19530")

		c, err := Load(p, nil)
		require.NoError(t, err)
		assert.Equal(t, 12345, c.Milvus.Grpc.Port.Val)
	})

	t.Run("StorageEnvIsIgnored", func(t *testing.T) {
		t.Setenv("MILVUS_STORAGE_ADDRESS", "10.0.0.1")

		c, err := Load(p, nil)
		require.NoError(t, err)
		assert.Equal(t, "localhost", c.Milvus.Storage.Address.Val)
	})

	t.Run("CredentialEnvApplies", func(t *testing.T) {
		t.Setenv("MILVUS_STORAGE_AUTH_SECRET_ACCESS_KEY", "sk")

		c, err := Load(p, nil)
		require.NoError(t, err)
		assert.Equal(t, "sk", c.Milvus.Storage.Auth.SecretAccessKey.Val)
	})
}

func TestLoad_RestorePersistence(t *testing.T) {
	clearEncryptionEnv := func(t *testing.T) {
		t.Helper()
		for _, name := range []string{"RESTORE_PERSISTENCE_ENCRYPTION_KEY_ID", "RESTORE_PERSISTENCE_ENCRYPTION_KEY"} {
			t.Setenv(name, "")
			require.NoError(t, os.Unsetenv(name))
		}
	}

	t.Run("Defaults", func(t *testing.T) {
		clearEncryptionEnv(t)

		c, err := Load("", nil)
		require.NoError(t, err)

		p := c.Restore.Persistence
		assert.False(t, p.Enabled.Val)
		assert.False(t, p.SaveOnProgress.Val)
		assert.Equal(t, ProviderLocal, p.Storage.Provider.Val)
		assert.Equal(t, "restore-state", p.Storage.RootPath.Val)
		assert.Equal(t, "a-bucket", p.Storage.BucketName.Val)
		assert.False(t, p.Encryption.Enabled.Val)
		assert.True(t, p.Encryption.Key.IsSecret())
	})

	t.Run("FileAndOverride", func(t *testing.T) {
		clearEncryptionEnv(t)

		file := writeYAML(t, `restore:
  persistence:
    enabled: true
    saveOnProgress: true
    storage:
      provider: local
      rootPath: /state/from-yaml
    encryption:
      enabled: true
      keyID: first
      key: example-test-value
`)
		c, err := Load(file, map[string]string{"restore.persistence.storage.rootPath": "/state/override"})
		require.NoError(t, err)

		p := c.Restore.Persistence
		assert.True(t, p.Enabled.Val)
		assert.True(t, p.SaveOnProgress.Val)
		assert.Equal(t, ProviderLocal, p.Storage.Provider.Val)
		assert.Equal(t, "/state/override", p.Storage.RootPath.Val)
		assert.True(t, p.Encryption.Enabled.Val)
		assert.Equal(t, "first", p.Encryption.KeyID.Val)
		assert.Equal(t, "example-test-value", p.Encryption.Key.Val)

		c, err = Load(file, map[string]string{"restore.persistence.enabled": "false"})
		require.NoError(t, err)
		assert.False(t, c.Restore.Persistence.Enabled.Val)
	})

	t.Run("EncryptionKeySources", func(t *testing.T) {
		clearEncryptionEnv(t)

		file := writeYAML(t, `restore:
  persistence:
    encryption:
      keyID: yaml-id
      key: yaml-key
`)
		t.Setenv("RESTORE_PERSISTENCE_ENCRYPTION_KEY", "env-key")
		c, err := Load(file, nil)
		require.NoError(t, err)
		e := c.Restore.Persistence.Encryption
		assert.False(t, e.Enabled.Val)
		assert.Equal(t, "yaml-id", e.KeyID.Val)
		assert.Equal(t, "env-key", e.Key.Val)
		assert.Equal(t, param.SourceEnv, e.Key.Used.Kind)

		t.Setenv("RESTORE_PERSISTENCE_ENCRYPTION_KEY_ID", "env-id")
		c, err = Load(file, map[string]string{"restore.persistence.encryption.key": "override-key"})
		require.NoError(t, err)
		e = c.Restore.Persistence.Encryption
		assert.Equal(t, "env-id", e.KeyID.Val)
		assert.Equal(t, param.SourceEnv, e.KeyID.Used.Kind)
		assert.Equal(t, "override-key", e.Key.Val)
		assert.Equal(t, param.SourceOverride, e.Key.Used.Kind)
	})
}

func TestConfig_WriteTable(t *testing.T) {
	c, err := Load("", map[string]string{"milvus.password": "supersecret123"})
	require.NoError(t, err)

	var buf strings.Builder
	require.NoError(t, c.WriteTable(&buf))

	out := buf.String()
	assert.Contains(t, out, "Milvus.Grpc.Address")
	assert.Contains(t, out, "Milvus.Storage.Auth.AccessKeyID")
	assert.Contains(t, out, "Backup.Storage.RootPath")
	assert.Contains(t, out, "override")
	assert.NotContains(t, out, "supersecret123")
	assert.Contains(t, out, "****")
}
