package migrate

import (
	"context"
	"fmt"
	"sync"
	"time"

	aws "github.com/aws/aws-sdk-go-v2/aws"
	"go.uber.org/zap"
	"golang.org/x/oauth2"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/cloud"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/storage"
)

var (
	_ aws.CredentialsProvider = (*volume)(nil)
	_ oauth2.TokenSource      = (*volume)(nil)
)

type volume struct {
	clusterID string
	prefix    string

	cloudCli cloud.Client

	currentResp struct {
		mu         sync.RWMutex
		expiration time.Time
		resp       *cloud.ApplyVolumeResp
	}

	logger *zap.Logger
}

func newVolume(clusterID, prefix string, cloudCli cloud.Client) *volume {
	return &volume{
		clusterID: clusterID,
		prefix:    prefix,
		cloudCli:  cloudCli,
		logger:    log.L().With(zap.String("cluster_id", clusterID), zap.String("prefix", prefix)),
	}
}

func (v *volume) awsValue() aws.Credentials {
	return aws.Credentials{
		AccessKeyID:     v.currentResp.resp.Credentials.TmpAK,
		SecretAccessKey: v.currentResp.resp.Credentials.TmpSK,
		SessionToken:    v.currentResp.resp.Credentials.SessionToken,
		CanExpire:       true,
		Expires:         v.currentResp.expiration,
	}
}

func (v *volume) oauth2Token() *oauth2.Token {
	if v.currentResp.resp == nil {
		return nil
	}
	return &oauth2.Token{AccessToken: v.currentResp.resp.Credentials.SessionToken, Expiry: v.currentResp.expiration}
}

// Retrieve serves the S3 client a temporary volume credential, applying for a
// fresh one through the cloud API when the cached one expired. The S3 signing
// middleware calls it per operation; the cache below keeps that at one Apply
// per expiry window.
func (v *volume) Retrieve(ctx context.Context) (aws.Credentials, error) {
	v.logger.Debug("retrieve volume credential")
	v.currentResp.mu.RLock()
	if !v.isExpired() {
		creds := v.awsValue()
		v.currentResp.mu.RUnlock()
		v.logger.Debug("volume credential not expired, return cached credential")
		return creds, nil
	}
	v.currentResp.mu.RUnlock()

	v.currentResp.mu.Lock()
	defer v.currentResp.mu.Unlock()
	if !v.isExpired() {
		return v.awsValue(), nil
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	v.logger.Info("volume credential expired, apply new credential")
	if err := v.apply(ctx); err != nil {
		return aws.Credentials{}, err
	}

	return v.awsValue(), nil
}

func (v *volume) isExpired() bool {
	return v.currentResp.resp == nil || time.Now().After(v.currentResp.expiration)
}

func (v *volume) Token() (*oauth2.Token, error) {
	v.logger.Debug("get volume token")

	v.currentResp.mu.RLock()
	token := v.oauth2Token()
	v.currentResp.mu.RUnlock()
	if token.Valid() {
		v.logger.Debug("volume token not expired, return cached token")
		return token, nil
	}

	v.currentResp.mu.Lock()
	defer v.currentResp.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	token = v.oauth2Token()
	if token.Valid() {
		return token, nil
	}

	if err := v.apply(ctx); err != nil {
		return nil, fmt.Errorf("migrate: get volume token %w", err)
	}
	v.logger.Debug("get volume token done")

	return v.oauth2Token(), nil
}

func (v *volume) applyInitial(ctx context.Context) (cloud.ApplyVolumeResp, error) {
	v.currentResp.mu.Lock()
	defer v.currentResp.mu.Unlock()

	if err := v.apply(ctx); err != nil {
		return cloud.ApplyVolumeResp{}, err
	}
	return *v.currentResp.resp, nil
}

func (v *volume) apply(ctx context.Context) error {
	v.logger.Info("apply volume, it will take about 10 seconds")
	start := time.Now()
	resp, err := v.cloudCli.ApplyVolume(ctx, v.clusterID, v.prefix)
	if err != nil {
		return fmt.Errorf("migrate: apply volume %w", err)
	}
	v.logger.Info("apply volume done", zap.Duration("cost", time.Since(start)))

	expiration, err := time.Parse(time.RFC3339, resp.Credentials.ExpireTime)
	if err != nil {
		return fmt.Errorf("migrate: parse expire time %w", err)
	}

	v.currentResp.resp = resp
	v.currentResp.expiration = expiration

	return nil
}

type volumeStorageFactory func(ctx context.Context, vol *volume, resp cloud.ApplyVolumeResp) (storage.Client, error)

func newVolumeStorage(ctx context.Context, vol *volume, resp cloud.ApplyVolumeResp) (storage.Client, error) {
	var cred storage.Credential
	switch resp.Cloud {
	case cfg.ProviderGCP:
		cred = storage.Credential{Type: storage.OAuth2TokenSource, OAuth2TokenSource: vol}
	case cfg.ProviderAWS:
		cred = storage.Credential{Type: storage.AWSCredProvider, AWSCredProvider: vol}
	default:
		return nil, fmt.Errorf("migrate: unsupported cloud provider %s", resp.Cloud)
	}

	storeCfg := storage.Config{
		Provider:   resp.Cloud,
		Endpoint:   resp.Endpoint,
		Region:     resp.Region,
		UseSSL:     true,
		Credential: cred,
		Bucket:     resp.BucketName,
	}

	cli, err := storage.NewClient(ctx, storeCfg)
	if err != nil {
		return nil, fmt.Errorf("migrate: new volume storage %w", err)
	}

	return cli, nil
}
