package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
)

type trackingReadCloser struct {
	io.Reader
	closed *atomic.Int32
}

func (r *trackingReadCloser) Close() error {
	r.closed.Add(1)
	return nil
}

type stubStreamClient struct {
	Client

	cfg      Config
	iterFn   func(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error]
	getFn    func(ctx context.Context, key string) (*Object, error)
	uploadFn func(ctx context.Context, i UploadObjectInput) error
}

func (s *stubStreamClient) Config() Config { return s.cfg }

func (s *stubStreamClient) NewObjectIter(ctx context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
	return s.iterFn(ctx, prefix, recursive)
}

func (s *stubStreamClient) GetObject(ctx context.Context, key string) (*Object, error) {
	return s.getFn(ctx, key)
}

func (s *stubStreamClient) UploadObject(ctx context.Context, i UploadObjectInput) error {
	return s.uploadFn(ctx, i)
}

func TestNewCopierOpt(t *testing.T) {
	tests := []struct {
		name     string
		transfer cfg.TransferConfig
		want     CopierOpt
		wantErr  string
	}{
		{
			name: "EmptyModeDefaultsToAuto",
			transfer: cfg.TransferConfig{
				Concurrency:               param.Value[int]{Val: 16},
				MultipartCopyThresholdMiB: param.Value[int64]{Val: 64},
			},
			want: CopierOpt{Mode: CopyModeAuto, Concurrency: 16, MultipartThreshold: 64 * _MiB},
		},
		{
			name: "AutoMode",
			transfer: cfg.TransferConfig{
				Mode: param.Value[string]{Val: cfg.TransferAuto},
			},
			want: CopierOpt{Mode: CopyModeAuto},
		},
		{
			name: "DirectModeAndZeroThreshold",
			transfer: cfg.TransferConfig{
				Mode:        param.Value[string]{Val: cfg.TransferDirect},
				Concurrency: param.Value[int]{Val: 32},
			},
			want: CopierOpt{Mode: CopyModeDirect, Concurrency: 32},
		},
		{
			name: "StreamingMode",
			transfer: cfg.TransferConfig{
				Mode:                      param.Value[string]{Val: cfg.TransferStreaming},
				Concurrency:               param.Value[int]{Val: 8},
				MultipartCopyThresholdMiB: param.Value[int64]{Val: 500},
			},
			want: CopierOpt{Mode: CopyModeStreaming, Concurrency: 8, MultipartThreshold: 500 * _MiB},
		},
		{
			name:     "InvalidMode",
			transfer: cfg.TransferConfig{Mode: param.Value[string]{Val: "bogus"}},
			wantErr:  "unsupported copy mode",
		},
		{
			name:     "UpperCaseRejected",
			transfer: cfg.TransferConfig{Mode: param.Value[string]{Val: "AUTO"}},
			wantErr:  "unsupported copy mode",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewCopierOpt(tt.transfer)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestNewCopier(t *testing.T) {
	s3Cli := func(provider, endpoint, region, bucket string) *s3Client {
		return &s3Client{cfg: Config{Provider: provider, Endpoint: endpoint, Region: region, UseSSL: region != "", Bucket: bucket}}
	}
	azCli := func(endpoint, region, acct, bucket string) *azureClient {
		return &azureClient{cfg: Config{Provider: cfg.ProviderAzure, Endpoint: endpoint, Region: region, UseSSL: true, Bucket: bucket, Credential: Credential{AzureAccountName: acct}}}
	}

	s3East := s3Cli(cfg.ProviderS3, "s3.us-east-1.amazonaws.com:443", "us-east-1", "src-bkt")
	s3EastDest := s3Cli(cfg.ProviderS3, "s3.us-east-1.amazonaws.com:443", "us-east-1", "dest-bkt")
	s3West := s3Cli(cfg.ProviderS3, "s3.us-west-2.amazonaws.com:443", "us-west-2", "west-bkt")
	minioA := s3Cli(cfg.ProviderMinio, "minio-a:9000", "", "bkt-a")
	minioB := s3Cli(cfg.ProviderMinio, "minio-b:9000", "", "bkt-b")
	aliyun := s3Cli(cfg.ProviderAliyun, "oss-cn-hangzhou.aliyuncs.com:443", "cn-hangzhou", "oss-bkt")
	azureAcctA := azCli("core.windows.net:443", "westus2", "accta", "src-container")
	azureAcctB := azCli("core.windows.net", "eastus", "acctb", "dest-container")
	azureChina := azCli("core.chinacloudapi.cn:443", "chinaeast2", "acctcn", "cn-container")
	gcpSrc := &gcpClient{Client: &minioClient{cfg: Config{Provider: cfg.ProviderGCP, Endpoint: "storage.googleapis.com:443", UseSSL: true, Bucket: "gcs-src"}}}
	gcpDest := &gcpClient{Client: &minioClient{cfg: Config{Provider: cfg.ProviderGCP, Endpoint: "storage.googleapis.com:443", UseSSL: true, Bucket: "gcs-dest"}}}
	gcpNativeSrc := &gcpNativeClient{cfg: Config{Provider: cfg.ProviderGCPNative, Endpoint: "storage.googleapis.com:443", UseSSL: true, Bucket: "gcs-native-src"}}
	gcpNativeDest := &gcpNativeClient{cfg: Config{Provider: cfg.ProviderGCPNative, Endpoint: "storage.googleapis.com:443", UseSSL: true, Bucket: "gcs-native-dest"}}
	localSrc := newLocalClient(Config{Provider: cfg.ProviderLocal})
	localDest := newLocalClient(Config{Provider: cfg.ProviderLocal})
	customSrc := &stubStreamClient{cfg: Config{Bucket: "custom-src"}}
	customDest := &stubStreamClient{cfg: Config{Bucket: "custom-dest"}}

	t.Run("RejectsNilClientsAndUnsupportedMode", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			src  Client
			dest Client
			mode CopyMode
		}{
			{name: "NilSrc", src: nil, dest: localDest},
			{name: "NilDest", src: localSrc, dest: nil},
			{name: "UnsupportedMode", src: localSrc, dest: localDest, mode: CopyMode(99)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cp, err := NewCopier(tc.src, tc.dest, CopierOpt{Mode: tc.mode})
				assert.Error(t, err)
				assert.Nil(t, cp)
			})
		}
	})

	t.Run("StreamingModeAlwaysReturnsStreamCopier", func(t *testing.T) {
		cp, err := NewCopier(s3East, s3EastDest, CopierOpt{Mode: CopyModeStreaming, Concurrency: 4})
		require.NoError(t, err)
		assert.IsType(t, (*streamCopier)(nil), cp)
	})

	t.Run("AutoModeRouting", func(t *testing.T) {
		tests := []struct {
			name     string
			src      Client
			dest     Client
			wantType any
		}{
			{name: "Local", src: localSrc, dest: localDest, wantType: (*localCopier)(nil)},
			{name: "GCPNative", src: gcpNativeSrc, dest: gcpNativeDest, wantType: (*gcpNativeCopier)(nil)},
			{name: "GCPXML", src: gcpSrc, dest: gcpDest, wantType: (*minioCopier)(nil)},
			{name: "S3SameBackend", src: s3East, dest: s3EastDest, wantType: (*s3Copier)(nil)},
			{name: "AzureCrossAccountSameCloud", src: azureAcctA, dest: azureAcctB, wantType: (*azureCopier)(nil)},
			{name: "AzureDifferentCloudFallsBackToStream", src: azureAcctA, dest: azureChina, wantType: (*streamCopier)(nil)},
			{name: "MinioDifferentEndpointFallsBackToStream", src: minioA, dest: minioB, wantType: (*streamCopier)(nil)},
			{name: "S3DifferentRegionFallsBackToStream", src: s3East, dest: s3West, wantType: (*streamCopier)(nil)},
			{name: "S3DifferentProviderFallsBackToStream", src: s3East, dest: aliyun, wantType: (*streamCopier)(nil)},
			{name: "CrossBackendFallsBackToStream", src: s3East, dest: azureAcctA, wantType: (*streamCopier)(nil)},
			{name: "CustomClientsFallBackToStream", src: customSrc, dest: customDest, wantType: (*streamCopier)(nil)},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				cp, err := NewCopier(tt.src, tt.dest, CopierOpt{Mode: CopyModeAuto})
				require.NoError(t, err)
				assert.IsType(t, tt.wantType, cp)
			})
		}
	})

	t.Run("DirectModeOverridesAndRejections", func(t *testing.T) {
		for _, tt := range []struct {
			name     string
			src      Client
			dest     Client
			wantType any
			wantErr  string
		}{
			{name: "S3CrossRegionOverride", src: s3East, dest: s3West, wantType: (*s3Copier)(nil)},
			{name: "MinioToS3Override", src: minioA, dest: s3EastDest, wantType: (*s3Copier)(nil)},
			{name: "IncompatibleBackends", src: s3East, dest: azureAcctA, wantErr: "between s3 and azure"},
			{name: "IncompatibleGCPVariants", src: gcpSrc, dest: gcpNativeDest, wantErr: "between gcp and gcpnative"},
			{name: "UnknownClients", src: customSrc, dest: customDest, wantErr: "between unknown and unknown"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				cp, err := NewCopier(tt.src, tt.dest, CopierOpt{Mode: CopyModeDirect})
				if tt.wantErr != "" {
					assert.ErrorContains(t, err, tt.wantErr)
					assert.Nil(t, cp)
					return
				}
				require.NoError(t, err)
				assert.IsType(t, tt.wantType, cp)
			})
		}
	})

	t.Run("ForwardsMultipartThreshold", func(t *testing.T) {
		cp, err := NewCopier(s3East, s3EastDest, CopierOpt{Mode: CopyModeDirect, MultipartThreshold: 32 * _MiB})
		require.NoError(t, err)
		assert.EqualValues(t, 32*_MiB, cp.(*s3Copier).multipartThreshold)

		azCP, err := NewCopier(azureAcctA, azureAcctB, CopierOpt{Mode: CopyModeAuto, MultipartThreshold: 64 * _MiB})
		require.NoError(t, err)
		assert.EqualValues(t, 64*_MiB, azCP.(*azureCopier).multipartThreshold)
	})
}

func TestStreamCopier(t *testing.T) {
	t.Run("CopyObjectsRespectsConcurrencyPreservesInputAndTracksBytes", func(t *testing.T) {
		var inFlight, maxInFlight atomic.Int32
		gate := make(chan struct{})
		twoEntered := make(chan struct{})
		var enteredOnce sync.Once

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			getFn: func(_ context.Context, key string) (*Object, error) {
				data := []byte(key)
				return &Object{Length: int64(len(data)), Body: io.NopCloser(bytes.NewReader(data))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(_ context.Context, i UploadObjectInput) error {
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if cur == 2 {
					enteredOnce.Do(func() { close(twoEntered) })
				}
				<-gate
				defer inFlight.Add(-1)
				_, err := io.Copy(io.Discard, i.Body)
				return err
			},
		}

		attrs := []CopyAttr{
			{Src: ObjectAttr{Key: "k1", Length: 2}, DestKey: "d1"},
			{Src: ObjectAttr{Key: "k22", Length: 3}, DestKey: "d2"},
			{Src: ObjectAttr{Key: "k333", Length: 4}, DestKey: "d3"},
			{Src: ObjectAttr{Key: "dir/", Length: 0}, DestKey: "ddir/"},
		}
		origKeys := []string{attrs[0].Src.Key, attrs[1].Src.Key, attrs[2].Src.Key, attrs[3].Src.Key}

		cp := newStreamCopier(src, dest, 2)
		var copied atomic.Int64
		done := make(chan error, 1)
		go func() {
			done <- cp.CopyObjects(t.Context(), attrs, nil, WithCopied(&copied))
		}()

		<-twoEntered
		close(gate)
		require.NoError(t, <-done)

		assert.LessOrEqual(t, maxInFlight.Load(), int32(2))
		assert.EqualValues(t, 9, copied.Load())
		assert.Equal(t, origKeys, []string{attrs[0].Src.Key, attrs[1].Src.Key, attrs[2].Src.Key, attrs[3].Src.Key})
	})

	t.Run("CopyPrefixRemapsKeysAndSkipsDirPlaceholders", func(t *testing.T) {
		var mu sync.Mutex
		got := make(map[string][]byte)

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			iterFn: func(_ context.Context, prefix string, recursive bool) iter.Seq2[ObjectAttr, error] {
				assert.Equal(t, "src/", prefix)
				assert.True(t, recursive)
				return func(yield func(ObjectAttr, error) bool) {
					items := []ObjectAttr{
						{Key: "src/dir/", Length: 0},
						{Key: "src/a.txt", Length: 3},
						{Key: "src/sub/b.txt", Length: 4},
					}
					for _, item := range items {
						if !yield(item, nil) {
							return
						}
					}
				}
			},
			getFn: func(_ context.Context, key string) (*Object, error) {
				payload := []byte(key)
				return &Object{Length: int64(len(payload)), Body: io.NopCloser(bytes.NewReader(payload))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(_ context.Context, i UploadObjectInput) error {
				data, err := io.ReadAll(i.Body)
				if err != nil {
					return err
				}
				mu.Lock()
				got[i.Key] = data
				mu.Unlock()
				return nil
			},
		}

		// concurrency <= 0 uses _defaultCopyConcurrency, and omitting WithCopied works cleanly.
		cp := newStreamCopier(src, dest, 0)
		require.NoError(t, cp.CopyPrefix(t.Context(), "src/", "dest/"))
		assert.Equal(t, map[string][]byte{
			"dest/a.txt":     []byte("src/a.txt"),
			"dest/sub/b.txt": []byte("src/sub/b.txt"),
		}, got)
	})

	t.Run("CopyPrefixStopsInflightCopiesOnIterError", func(t *testing.T) {
		started := make(chan struct{})
		released := make(chan struct{})

		src := &stubStreamClient{
			cfg: Config{Bucket: "src-bkt"},
			iterFn: func(context.Context, string, bool) iter.Seq2[ObjectAttr, error] {
				return func(yield func(ObjectAttr, error) bool) {
					if !yield(ObjectAttr{Key: "src/a", Length: 5}, nil) {
						return
					}
					<-started
					yield(ObjectAttr{}, errors.New("list failed"))
				}
			},
			getFn: func(context.Context, string) (*Object, error) {
				return &Object{Length: 5, Body: io.NopCloser(bytes.NewReader([]byte("hello")))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest-bkt"},
			uploadFn: func(ctx context.Context, i UploadObjectInput) error {
				if _, err := io.ReadFull(i.Body, make([]byte, 3)); err != nil {
					close(started)
					return err
				}
				close(started)
				<-ctx.Done()
				close(released)
				return ctx.Err()
			},
		}

		var copied atomic.Int64
		err := newStreamCopier(src, dest, 2).CopyPrefix(t.Context(), "src/", "dest/", WithCopied(&copied))
		require.ErrorContains(t, err, "list failed")
		<-released
		assert.Zero(t, copied.Load())
	})

	t.Run("RetriesAndRollsBackPartialAttemptBytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			payload := []byte("hello streaming")
			var closed atomic.Int32
			var uploadAttempts atomic.Int32
			var uploaded []byte
			var copied atomic.Int64

			src := &stubStreamClient{
				cfg: Config{Bucket: "src"},
				getFn: func(_ context.Context, key string) (*Object, error) {
					assert.Equal(t, "src/obj", key)
					return &Object{
						Length: int64(len(payload)),
						Body:   &trackingReadCloser{Reader: bytes.NewReader(payload), closed: &closed},
					}, nil
				},
			}
			dest := &stubStreamClient{
				cfg: Config{Bucket: "dest"},
				uploadFn: func(_ context.Context, i UploadObjectInput) error {
					if uploadAttempts.Add(1) == 1 {
						if _, err := io.ReadFull(i.Body, make([]byte, 5)); err != nil {
							return err
						}
						assert.EqualValues(t, 5, copied.Load())
						return errors.New("transient upload failure")
					}
					var err error
					uploaded, err = io.ReadAll(i.Body)
					return err
				},
			}

			err := newStreamCopier(src, dest, 2).CopyObjects(t.Context(), []CopyAttr{{
				Src:     ObjectAttr{Key: "src/obj", Length: int64(len(payload))},
				DestKey: "dest/obj",
			}}, WithCopied(&copied))
			require.NoError(t, err)
			assert.EqualValues(t, 2, uploadAttempts.Load())
			assert.EqualValues(t, 2, closed.Load())
			assert.Equal(t, payload, uploaded)
			assert.EqualValues(t, len(payload), copied.Load())
		})
	})

	t.Run("MissingSourceFailsFastWithErrObjectNotFound", func(t *testing.T) {
		var attempts atomic.Int32
		src := &stubStreamClient{
			cfg: Config{Bucket: "src"},
			getFn: func(_ context.Context, key string) (*Object, error) {
				attempts.Add(1)
				return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, key)
			},
		}
		dest := &stubStreamClient{cfg: Config{Bucket: "dest"}}

		var copied atomic.Int64
		err := newStreamCopier(src, dest, 2).CopyObjects(t.Context(), []CopyAttr{{
			Src:     ObjectAttr{Key: "missing", Length: 10},
			DestKey: "dest/obj",
		}}, WithCopied(&copied))
		assert.ErrorIs(t, err, ErrObjectNotFound)
		assert.EqualValues(t, 1, attempts.Load())
		assert.Zero(t, copied.Load())
	})

	t.Run("WorkerFailureWinsOverCanceledAcquireAndRollsBackBytes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := &stubStreamClient{
				cfg: Config{Bucket: "src"},
				getFn: func(context.Context, string) (*Object, error) {
					return &Object{Length: 10, Body: io.NopCloser(bytes.NewReader([]byte("0123456789")))}, nil
				},
			}
			dest := &stubStreamClient{
				cfg: Config{Bucket: "dest"},
				uploadFn: func(_ context.Context, i UploadObjectInput) error {
					if _, err := io.ReadFull(i.Body, make([]byte, 4)); err != nil {
						return err
					}
					return errors.New("upload Boom")
				},
			}

			var copied atomic.Int64
			err := newStreamCopier(src, dest, 1).CopyObjects(t.Context(), []CopyAttr{
				{Src: ObjectAttr{Key: "a", Length: 10}, DestKey: "da"},
				{Src: ObjectAttr{Key: "b", Length: 10}, DestKey: "db"},
				{Src: ObjectAttr{Key: "c", Length: 10}, DestKey: "dc"},
			}, WithCopied(&copied))
			require.ErrorContains(t, err, "upload Boom")
			assert.Zero(t, copied.Load())
		})
	})

	t.Run("RollsBackBytesWhenCanceledMidAcquire", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		entered := make(chan struct{})

		src := &stubStreamClient{
			cfg: Config{Bucket: "src"},
			getFn: func(context.Context, string) (*Object, error) {
				return &Object{Length: 8, Body: io.NopCloser(bytes.NewReader([]byte("12345678")))}, nil
			},
		}
		dest := &stubStreamClient{
			cfg: Config{Bucket: "dest"},
			uploadFn: func(uCtx context.Context, i UploadObjectInput) error {
				if _, err := io.ReadFull(i.Body, make([]byte, 5)); err != nil {
					close(entered)
					return err
				}
				close(entered)
				<-uCtx.Done()
				return uCtx.Err()
			},
		}

		var copied atomic.Int64
		done := make(chan error, 1)
		go func() {
			done <- newStreamCopier(src, dest, 1).CopyObjects(ctx, []CopyAttr{
				{Src: ObjectAttr{Key: "a", Length: 8}, DestKey: "da"},
				{Src: ObjectAttr{Key: "b", Length: 8}, DestKey: "db"},
			}, WithCopied(&copied))
		}()

		<-entered
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled)
		assert.Zero(t, copied.Load())
	})
}
