package storage

import (
	"bytes"
	"encoding/base64"
	"net/url"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

// azureSharedKey builds the key pair a shared-key SAS is signed with: the SDK
// requires a base64-decodable 256-bit key, which no printable string is.
func azureSharedKey() string {
	return base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("k"), 32))
}

func TestCrossAccountAzure(t *testing.T) {
	azure := func(account string) Config {
		return Config{
			Provider:   cfg.ProviderAzure,
			Endpoint:   "core.windows.net:443",
			Bucket:     "bucket",
			Credential: Credential{Type: Static, AK: account, SK: azureSharedKey(), AzureAccountName: account},
		}
	}

	tests := []struct {
		name string
		src  Config
		dest Config
		want bool
	}{
		{"TwoAccounts", azure("milvus-account"), azure("backup-account"), true},
		{"OneAccount", azure("account"), azure("account"), false},
		// The same account behind two endpoints is still one account: its
		// reads need no SAS, and Milvus rejects one there as an input error.
		{
			"OneAccountTwoEndpoints", azure("account"), func() Config {
				c := azure("account")
				c.Endpoint = "privatelink.blob.core.windows.net:443"
				return c
			}(), false,
		},
		{"AzureToS3", azure("account"), Config{Provider: cfg.ProviderS3}, false},
		{"S3ToAzure", Config{Provider: cfg.ProviderS3}, azure("account"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, CrossAccountAzure(tt.src, tt.dest))
		})
	}
}

func TestResolveSourceSAS(t *testing.T) {
	// An operator-provided token is passed through as the escape hatch for
	// accounts whose key milvus-backup cannot sign with — trimmed to the bare
	// query, which is the shape the extfs field and Milvus both expect.
	t.Run("UsesTheExplicitToken", func(t *testing.T) {
		storeCfg := Config{Provider: cfg.ProviderAzure, SourceSAS: "?sv=2024-08-04&sig=abc"}

		got, err := ResolveSourceSAS(t.Context(), storeCfg)
		require.NoError(t, err)
		assert.Equal(t, "sv=2024-08-04&sig=abc", got.SourceSAS)
	})

	// A shared key signs a container-scoped service SAS locally: the token is a
	// query naming the container, the read permission, and a signature.
	t.Run("MintsAServiceSASFromTheSharedKey", func(t *testing.T) {
		storeCfg := Config{
			Provider:   cfg.ProviderAzure,
			Endpoint:   "core.windows.net:443",
			Bucket:     "milvus-bucket",
			Credential: Credential{Type: Static, AK: "milvusaccount", SK: azureSharedKey(), AzureAccountName: "milvusaccount"},
		}

		got, err := ResolveSourceSAS(t.Context(), storeCfg)
		require.NoError(t, err)

		query, err := url.ParseQuery(got.SourceSAS)
		require.NoError(t, err)
		assert.Equal(t, "c", query.Get("sr"))
		assert.Contains(t, query.Get("sp"), "r")
		assert.NotEmpty(t, query.Get("sig"))
		start, err := time.Parse(sas.TimeFormat, query.Get("st"))
		require.NoError(t, err)
		assert.False(t, start.After(time.Now().UTC()))
		expiry, err := time.Parse(sas.TimeFormat, query.Get("se"))
		require.NoError(t, err)
		assert.True(t, expiry.After(time.Now().UTC()))
	})

	// azblob/sas formats StartTime/ExpiryTime with a literal "Z" layout without
	// calling .UTC(); pass a non-UTC time so a regression fails even on UTC CI
	// runners without mutating global time.Local.
	t.Run("UsesUTCTimestampsInNonUTCTimezone", func(t *testing.T) {
		storeCfg := Config{
			Provider:   cfg.ProviderAzure,
			Endpoint:   "core.windows.net:443",
			Bucket:     "milvus-bucket",
			Credential: Credential{Type: Static, AK: "milvusaccount", SK: azureSharedKey(), AzureAccountName: "milvusaccount"},
		}

		// 2026-11-25 16:00:00 +08:00 == 2026-11-25 08:00:00 UTC.
		nonUTC := time.Date(2026, 11, 25, 16, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
		token, err := mintSourceSASAt(t.Context(), storeCfg, nonUTC)
		require.NoError(t, err)

		query, err := url.ParseQuery(token)
		require.NoError(t, err)
		assert.Equal(t, "2026-11-25T07:59:50Z", query.Get("st"))
		assert.Equal(t, "2026-11-27T07:59:50Z", query.Get("se"))
	})

	// A credential that can neither sign nor delegate leaves nothing to mint
	// with, which is a configuration problem rather than a fallback case.
	t.Run("MintNeedsSharedKeyOrIAM", func(t *testing.T) {
		storeCfg := Config{
			Provider:   cfg.ProviderAzure,
			Credential: Credential{Type: AWSCredProvider, AzureAccountName: "milvusaccount"},
		}

		_, err := ResolveSourceSAS(t.Context(), storeCfg)
		assert.ErrorContains(t, err, "shared key or iam")
	})
}
