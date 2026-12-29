package storage

import (
	"testing"

	aws "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func TestNewTencentClientAWSCredProvider(t *testing.T) {
	t.Run("AcceptsInjectedAWSCredProvider", func(t *testing.T) {
		cli, err := newTencentClient(t.Context(), Config{
			Provider: cfg.ProviderTencent,
			Endpoint: "cos.ap-guangzhou.myqcloud.com",
			Region:   "ap-guangzhou",
			UseSSL:   true,
			Bucket:   "stage-bucket-1250000000",
			Credential: Credential{
				Type:            AWSCredProvider,
				AWSCredProvider: aws.AnonymousCredentials{},
			},
		})
		require.NoError(t, err)
		assert.Equal(t, "ap-guangzhou", cli.Config().Region)
		assert.Equal(t, "stage-bucket-1250000000", cli.Config().Bucket)
	})

	t.Run("RejectsNilAWSCredProvider", func(t *testing.T) {
		_, err := newTencentClient(t.Context(), Config{
			Provider:   cfg.ProviderTencent,
			Region:     "ap-guangzhou",
			Credential: Credential{Type: AWSCredProvider},
		})
		require.Error(t, err)
		assert.ErrorContains(t, err, "requires a provider")
	})
}
