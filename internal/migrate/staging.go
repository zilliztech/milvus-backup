package migrate

import (
	"context"
	"fmt"
	"strings"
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

const (
	_applyTimeout    = 30 * time.Second
	_oauthExpirySkew = 10 * time.Second // matches golang.org/x/oauth2 default expiryDelta
)

var (
	_ aws.CredentialsProvider = (*credProvider)(nil)
	_ oauth2.TokenSource      = (*credProvider)(nil)
)

// stagingTarget carries the resolved cloud staging client and destination
// coordinates produced by apply-volume and consumed by downstream leaves.
type stagingTarget struct {
	cli        storage.Client
	uploadPath string
	volumeName string
	dataPath   string
}

type cachedCreds struct {
	creds      cloud.Credentials
	expiration time.Time
}

// credProvider caches temporary volume credentials and re-applies through the
// cloud API when they expire. Both the AWS S3 signing middleware and the GCS
// OAuth2 transport call into it per request across concurrent workers.
type credProvider struct {
	clusterID string
	dataPath  string
	cloudCli  cloud.Client
	logger    *zap.Logger

	mu     sync.RWMutex
	cached *cachedCreds
}

func newCredProvider(clusterID, dataPath string, cloudCli cloud.Client) *credProvider {
	return &credProvider{
		clusterID: clusterID,
		dataPath:  dataPath,
		cloudCli:  cloudCli,
		logger:    log.L().With(zap.String("cluster_id", clusterID), zap.String("data_path", dataPath)),
	}
}

func (p *credProvider) validLocked(skew time.Duration) bool {
	return p.cached != nil && !time.Now().Add(skew).After(p.cached.expiration)
}

func (p *credProvider) applyInitial(ctx context.Context) (*cloud.ApplyVolumeResp, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.applyLocked(ctx)
}

func (p *credProvider) getOrRefresh(ctx context.Context, skew time.Duration) (cachedCreds, error) {
	p.mu.RLock()
	if p.validLocked(skew) {
		c := *p.cached
		p.mu.RUnlock()
		p.logger.Debug("volume credential not expired, return cached credential")
		return c, nil
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.validLocked(skew) {
		return *p.cached, nil
	}

	applyCtx, cancel := context.WithTimeout(ctx, _applyTimeout)
	defer cancel()

	p.logger.Info("volume credential expired, apply new credential")
	if _, err := p.applyLocked(applyCtx); err != nil {
		return cachedCreds{}, err
	}
	return *p.cached, nil
}

func (p *credProvider) applyLocked(ctx context.Context) (*cloud.ApplyVolumeResp, error) {
	p.logger.Info("apply volume, it will take about 10 seconds")
	start := time.Now()
	resp, err := p.cloudCli.ApplyVolume(ctx, p.clusterID, p.dataPath)
	if err != nil {
		return nil, fmt.Errorf("migrate: apply volume: %w", err)
	}
	p.logger.Info("apply volume done", zap.Duration("cost", time.Since(start)))

	expiration, err := time.Parse(time.RFC3339, resp.Credentials.ExpireTime)
	if err != nil {
		return nil, fmt.Errorf("migrate: parse expire time: %w", err)
	}

	p.cached = &cachedCreds{
		creds:      resp.Credentials,
		expiration: expiration,
	}
	return resp, nil
}

func (p *credProvider) Retrieve(ctx context.Context) (aws.Credentials, error) {
	c, err := p.getOrRefresh(ctx, 0)
	if err != nil {
		return aws.Credentials{}, err
	}
	return aws.Credentials{
		AccessKeyID:     c.creds.TmpAK,
		SecretAccessKey: c.creds.TmpSK,
		SessionToken:    c.creds.SessionToken,
		CanExpire:       true,
		Expires:         c.expiration,
	}, nil
}

func (p *credProvider) Token() (*oauth2.Token, error) {
	c, err := p.getOrRefresh(context.Background(), _oauthExpirySkew)
	if err != nil {
		return nil, fmt.Errorf("migrate: get volume token: %w", err)
	}
	return &oauth2.Token{
		AccessToken: c.creds.SessionToken,
		Expiry:      c.expiration,
	}, nil
}

func parseStagingEndpoint(raw string) (endpoint string, useSSL bool) {
	switch {
	case strings.HasPrefix(raw, "https://"):
		return strings.TrimPrefix(raw, "https://"), true
	case strings.HasPrefix(raw, "http://"):
		return strings.TrimPrefix(raw, "http://"), false
	default:
		return raw, true
	}
}

type volumeStorageFactory func(ctx context.Context, creds *credProvider, resp cloud.ApplyVolumeResp) (storage.Client, error)

func newStagingStorage(ctx context.Context, creds *credProvider, resp cloud.ApplyVolumeResp) (storage.Client, error) {
	provider, cred, err := resolveStagingCloud(resp.Cloud, creds)
	if err != nil {
		return nil, err
	}

	endpoint, useSSL := parseStagingEndpoint(resp.Endpoint)
	storeCfg := storage.Config{
		Provider:   provider,
		Endpoint:   endpoint,
		Region:     resp.Region,
		UseSSL:     useSSL,
		Credential: cred,
		Bucket:     resp.BucketName,
	}

	cli, err := storage.NewClient(ctx, storeCfg)
	if err != nil {
		return nil, fmt.Errorf("migrate: new volume storage: %w", err)
	}

	return cli, nil
}

func resolveStagingCloud(raw string, creds *credProvider) (string, storage.Credential, error) {
	switch strings.ToLower(raw) {
	case cfg.ProviderGCP:
		return cfg.ProviderGCP, storage.Credential{Type: storage.OAuth2TokenSource, OAuth2TokenSource: creds}, nil
	case cfg.ProviderAWS:
		return cfg.ProviderAWS, storage.Credential{Type: storage.AWSCredProvider, AWSCredProvider: creds}, nil
	case "ali", "alibaba", "alicloud", cfg.ProviderAliyun:
		return cfg.ProviderAliyun, storage.Credential{Type: storage.AWSCredProvider, AWSCredProvider: creds}, nil
	case "tc", cfg.ProviderTencent:
		return cfg.ProviderTencent, storage.Credential{Type: storage.AWSCredProvider, AWSCredProvider: creds}, nil
	default:
		return "", storage.Credential{}, fmt.Errorf("migrate: unsupported cloud provider: %s", raw)
	}
}
