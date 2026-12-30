package migrate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

type fakeCloudClient struct {
	applyFn   func(ctx context.Context, clusterID, dir string) (*cloud.ApplyVolumeResp, error)
	migrateFn func(ctx context.Context, source cloud.Source, dest cloud.Destination) (string, error)
}

func (f *fakeCloudClient) ApplyVolume(ctx context.Context, clusterID, dir string) (*cloud.ApplyVolumeResp, error) {
	return f.applyFn(ctx, clusterID, dir)
}

func (f *fakeCloudClient) Migrate(ctx context.Context, source cloud.Source, dest cloud.Destination) (string, error) {
	if f.migrateFn != nil {
		return f.migrateFn(ctx, source, dest)
	}
	return "", nil
}

func volumeResp(seq int, expiry time.Time) *cloud.ApplyVolumeResp {
	return &cloud.ApplyVolumeResp{
		Credentials: cloud.Credentials{
			ExpireTime:   expiry.UTC().Format(time.RFC3339Nano),
			SessionToken: fmt.Sprintf("token-%d", seq),
			TmpAK:        fmt.Sprintf("ak-%d", seq),
			TmpSK:        fmt.Sprintf("sk-%d", seq),
		},
	}
}

func TestCredProvider(t *testing.T) {
	t.Run("RetrieveCachesUntilExpiredAndRefreshes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			cli := &fakeCloudClient{
				applyFn: func(_ context.Context, clusterID, dir string) (*cloud.ApplyVolumeResp, error) {
					assert.Equal(t, "cluster-1", clusterID)
					assert.Equal(t, "task-1", dir)
					n := int(calls.Add(1))
					return volumeResp(n, time.Now().Add(time.Hour)), nil
				},
			}

			p := newCredProvider("cluster-1", "task-1", cli)

			creds1, err := p.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, "ak-1", creds1.AccessKeyID)
			assert.Equal(t, "sk-1", creds1.SecretAccessKey)
			assert.Equal(t, "token-1", creds1.SessionToken)
			assert.True(t, creds1.CanExpire)
			assert.Equal(t, int32(1), calls.Load())

			creds2, err := p.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, creds1, creds2)
			assert.Equal(t, int32(1), calls.Load())

			time.Sleep(time.Hour + time.Second)

			creds3, err := p.Retrieve(t.Context())
			require.NoError(t, err)
			assert.Equal(t, "ak-2", creds3.AccessKeyID)
			assert.Equal(t, "token-2", creds3.SessionToken)
			assert.Equal(t, int32(2), calls.Load())
		})
	})

	t.Run("TokenRespectsOAuthExpirySkewAndRefreshes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			cli := &fakeCloudClient{
				applyFn: func(_ context.Context, _, _ string) (*cloud.ApplyVolumeResp, error) {
					n := int(calls.Add(1))
					return volumeResp(n, time.Now().Add(time.Minute)), nil
				},
			}

			p := newCredProvider("cluster-1", "task-1", cli)

			tok1, err := p.Token()
			require.NoError(t, err)
			assert.Equal(t, "token-1", tok1.AccessToken)
			assert.True(t, tok1.Valid())
			assert.Equal(t, int32(1), calls.Load())

			// 51s elapsed leaves 9s (< 10s oauth2 skew), so Token refreshes before tok.Valid() turns false.
			time.Sleep(51 * time.Second)

			tok2, err := p.Token()
			require.NoError(t, err)
			assert.Equal(t, "token-2", tok2.AccessToken)
			assert.True(t, tok2.Valid())
			assert.Equal(t, int32(2), calls.Load())
		})
	})

	t.Run("ConcurrentRefreshAcrossExpirations", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			cli := &fakeCloudClient{
				applyFn: func(_ context.Context, _, _ string) (*cloud.ApplyVolumeResp, error) {
					n := int(calls.Add(1))
					return volumeResp(n, time.Now().Add(15*time.Second)), nil
				},
			}

			p := newCredProvider("cluster-1", "task-1", cli)

			const goroutines = 16
			const iterations = 20
			ctx := t.Context()
			var wg sync.WaitGroup
			for i := range goroutines {
				wg.Go(func() {
					for range iterations {
						if i%2 == 0 {
							creds, err := p.Retrieve(ctx)
							if assert.NoError(t, err) {
								assert.NotEmpty(t, creds.AccessKeyID)
							}
						} else {
							tok, err := p.Token()
							if assert.NoError(t, err) && assert.NotNil(t, tok) {
								assert.True(t, tok.Valid())
							}
						}
						time.Sleep(3 * time.Second)
					}
				})
			}
			wg.Wait()

			assert.Greater(t, calls.Load(), int32(1))
		})
	})

	t.Run("ApplyAndParseErrorsPropagate", func(t *testing.T) {
		errCli := &fakeCloudClient{
			applyFn: func(_ context.Context, _, _ string) (*cloud.ApplyVolumeResp, error) {
				return nil, errors.New("cloud unavailable")
			},
		}
		p := newCredProvider("cluster-1", "task-1", errCli)
		_, err := p.Retrieve(t.Context())
		require.Error(t, err)
		assert.ErrorContains(t, err, "cloud unavailable")
		_, err = p.Token()
		require.Error(t, err)
		assert.ErrorContains(t, err, "migrate: cloud unavailable")

		badTimeCli := &fakeCloudClient{
			applyFn: func(_ context.Context, _, _ string) (*cloud.ApplyVolumeResp, error) {
				return &cloud.ApplyVolumeResp{
					Credentials: cloud.Credentials{ExpireTime: "not-a-time"},
				}, nil
			},
		}
		_, err = newCredProvider("cluster-1", "task-1", badTimeCli).Retrieve(t.Context())
		require.Error(t, err)
		assert.ErrorContains(t, err, "parse expire time:")
	})
}

func TestNewStagingStorage(t *testing.T) {
	creds := newCredProvider("cluster-1", "task-1", nil)

	t.Run("PropagatesAWSRegionAndStripsEndpointScheme", func(t *testing.T) {
		cli, err := newStagingStorage(context.Background(), creds, cloud.ApplyVolumeResp{
			Cloud:      cfg.ProviderAWS,
			Endpoint:   "https://s3.amazonaws.com",
			Region:     "us-west-2",
			BucketName: "zilliz-stage-uat-us-west-2",
		})
		require.NoError(t, err)
		assert.Equal(t, "s3.amazonaws.com", cli.Config().Endpoint)
		assert.True(t, cli.Config().UseSSL)
		assert.Equal(t, "us-west-2", cli.Config().Region)
		assert.Equal(t, "zilliz-stage-uat-us-west-2", cli.Config().Bucket)

		httpCli, err := newStagingStorage(context.Background(), creds, cloud.ApplyVolumeResp{
			Cloud:      cfg.ProviderAWS,
			Endpoint:   "http://127.0.0.1:9000",
			Region:     "us-west-2",
			BucketName: "local-bucket",
		})
		require.NoError(t, err)
		assert.Equal(t, "127.0.0.1:9000", httpCli.Config().Endpoint)
		assert.False(t, httpCli.Config().UseSSL)
	})

	t.Run("BuildsGCPStagingClient", func(t *testing.T) {
		cli, err := newStagingStorage(context.Background(), creds, cloud.ApplyVolumeResp{
			Cloud:      cfg.ProviderGCP,
			Endpoint:   "storage.googleapis.com",
			BucketName: "zilliz-gcp-stage",
		})
		require.NoError(t, err)
		assert.Equal(t, "zilliz-gcp-stage", cli.Config().Bucket)
	})

	t.Run("MapsAlibabaAndTencentCloudAliases", func(t *testing.T) {
		tests := []struct {
			cloud        string
			endpoint     string
			region       string
			wantProvider string
		}{
			{cloud: "ali", endpoint: "oss-cn-hangzhou.aliyuncs.com", region: "cn-hangzhou", wantProvider: cfg.ProviderAliyun},
			{cloud: "alibaba", endpoint: "oss-ap-southeast-1.aliyuncs.com", region: "ap-southeast-1", wantProvider: cfg.ProviderAliyun},
			{cloud: "alicloud", endpoint: "oss-cn-shanghai.aliyuncs.com", region: "cn-shanghai", wantProvider: cfg.ProviderAliyun},
			{cloud: "aliyun", endpoint: "oss-cn-beijing.aliyuncs.com", region: "cn-beijing", wantProvider: cfg.ProviderAliyun},
			{cloud: "tc", endpoint: "cos.ap-guangzhou.myqcloud.com", region: "ap-guangzhou", wantProvider: cfg.ProviderTencent},
			{cloud: "tencent", endpoint: "cos.ap-shanghai.myqcloud.com", region: "ap-shanghai", wantProvider: cfg.ProviderTencent},
		}
		for _, tt := range tests {
			cli, err := newStagingStorage(context.Background(), creds, cloud.ApplyVolumeResp{
				Cloud:      tt.cloud,
				Endpoint:   tt.endpoint,
				Region:     tt.region,
				BucketName: "zilliz-stage-bucket",
			})
			require.NoError(t, err, "cloud=%s", tt.cloud)
			assert.Equal(t, tt.wantProvider, cli.Config().Provider)
			assert.Equal(t, tt.region, cli.Config().Region)
			assert.Equal(t, storage.AWSCredProvider, cli.Config().Credential.Type)
		}
	})

	t.Run("RejectsUnsupportedCloudProvider", func(t *testing.T) {
		_, err := newStagingStorage(context.Background(), creds, cloud.ApplyVolumeResp{Cloud: "unsupported-cloud"})
		require.Error(t, err)
		assert.ErrorContains(t, err, "unsupported cloud provider: unsupported-cloud")
	})
}
