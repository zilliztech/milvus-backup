package migrate

import (
	"context"
	"fmt"

	"github.com/imroc/req/v3"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/log"
)

type statusCoder interface {
	code() int
	message() string
}

type cloudResp[T any] struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data"`
}

func (c *cloudResp[T]) code() int       { return c.Code }
func (c *cloudResp[T]) message() string { return c.Message }

type credentials struct {
	ExpireTime   string `json:"expireTime"`
	SessionToken string `json:"sessionToken"`
	TmpAK        string `json:"tmpAK"`
	TmpSK        string `json:"tmpSK"`
}

// mask renders a set credential as a fixed mask, keeping empty empty so set
// and unset stay distinguishable. No value characters are retained: any
// retained character confirms guesses at weak values.
func mask(s string) string {
	if len(s) == 0 {
		return ""
	}
	return "****"
}

func (cred credentials) String() string {
	return fmt.Sprintf("expireTime: %s, sessionToken: %s, tmpAK: %s, tmpSK: %s",
		cred.ExpireTime, mask(cred.SessionToken), mask(cred.TmpAK), mask(cred.TmpSK))
}

type condition struct {
	MaxContentLength int `json:"maxContentLength"`
}

type applyVolumeResp struct {
	BucketName  string      `json:"bucketName"`
	Cloud       string      `json:"cloud"`
	Condition   condition   `json:"condition"`
	Credentials credentials `json:"credentials"`
	Endpoint    string      `json:"endpoint"`
	Region      string      `json:"region"`
	UploadPath  string      `json:"uploadPath"`
	VolumeName  string      `json:"volumeName"`
}

func (a applyVolumeResp) String() string {
	return fmt.Sprintf(
		"bucketName: %s, cloud: %s, condition: maxContentLength: %d, credentials: %s, endpoint: %s, region: %s, uploadPath: %s, volumeName: %s",
		mask(a.BucketName), a.Cloud, a.Condition.MaxContentLength, a.Credentials, a.Endpoint, a.Region, mask(a.UploadPath), a.VolumeName,
	)
}

type cloudClient interface {
	applyVolume(ctx context.Context, clusterID, dataPath string) (*applyVolumeResp, error)
	startMigrate(ctx context.Context, stageName, dataPath, clusterID string) (string, error)
}

var _ cloudClient = (*apiClient)(nil)

type apiClient struct {
	cli    *req.Client
	logger *zap.Logger
}

func newCloudClient(endpoint, apiKey string) *apiClient {
	cli := req.C().
		SetBaseURL(endpoint).
		SetCommonBearerAuthToken(apiKey)
	return &apiClient{cli: cli, logger: log.L()}
}

type applyVolumeReq struct {
	ClusterID string `json:"clusterId"`
	Path      string `json:"path"`
}

func (a *apiClient) checkResp(httpResp *req.Response, resp statusCoder, err error) error {
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	if httpResp.IsErrorState() {
		return fmt.Errorf("http status %s", httpResp.Status)
	}
	if resp.code() != 0 {
		return fmt.Errorf("api error: code=%d, message=%s", resp.code(), resp.message())
	}

	return nil
}

func (a *apiClient) applyVolume(ctx context.Context, clusterID, dataPath string) (*applyVolumeResp, error) {
	in := applyVolumeReq{ClusterID: clusterID, Path: dataPath}
	a.logger.Debug("send apply volume request", zap.Any("request", in))

	var out cloudResp[applyVolumeResp]
	resp, err := a.cli.R().
		SetContext(ctx).
		SetBody(in).
		SetSuccessResult(&out).
		Post("/v2/volumes/apply")
	if err := a.checkResp(resp, &out, err); err != nil {
		return nil, fmt.Errorf("cloud: apply volume: %w", err)
	}
	a.logger.Debug("apply volume response", zap.String("response", out.Data.String()))

	return &out.Data, nil
}

type migrateSource struct {
	StageName string `json:"stageName"`
	DataPath  string `json:"dataPath"`
}

type migrateDest struct {
	ClusterID string `json:"clusterId"`
}

type migrateReq struct {
	Source      migrateSource `json:"source"`
	Destination migrateDest   `json:"destination"`
}

type migrateResp struct {
	JobID string `json:"jobId"`
}

func (a *apiClient) startMigrate(ctx context.Context, stageName, dataPath, clusterID string) (string, error) {
	in := migrateReq{
		Source:      migrateSource{StageName: stageName, DataPath: dataPath},
		Destination: migrateDest{ClusterID: clusterID},
	}
	a.logger.Debug("send migrate request", zap.Any("request", in))

	var out cloudResp[migrateResp]
	resp, err := a.cli.R().
		SetContext(ctx).
		SetBody(in).
		SetSuccessResult(&out).
		Post("/v2/migrations/startByRemote")
	if err := a.checkResp(resp, &out, err); err != nil {
		return "", fmt.Errorf("cloud: start migrate job: %w", err)
	}
	a.logger.Debug("migrate response", zap.String("job_id", out.Data.JobID))

	return out.Data.JobID, nil
}
