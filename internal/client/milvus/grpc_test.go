package milvus

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	semver "github.com/Masterminds/semver/v3"
	grpcretry "github.com/grpc-ecosystem/go-grpc-middleware/retry"
	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/param"
	"github.com/zilliztech/milvus-backup/internal/log"
)

func TestGetBulkInsertStateMissingID(t *testing.T) {
	const missing = "import job does not exist, jobID=42"
	response := func(id int64, code int32, reason string) *milvuspb.GetImportStateResponse {
		return &milvuspb.GetImportStateResponse{Id: id, Status: &commonpb.Status{Code: code, Reason: reason}}
	}
	for _, tc := range []struct {
		name    string
		resp    *milvuspb.GetImportStateResponse
		rpcErr  error
		missing bool
	}{
		{"ImportError", response(0, 2100, missing+": importing data failed"), nil, true},
		{"ImportSystemError", response(0, 2101, missing+": importing data failed on server side"), nil, true},
		{"OtherIDInReason", response(0, 2101, missing+"0"), nil, false},
		{"ConflictingResponseID", response(420, 2101, missing), nil, false},
		{"MissingStatus", &milvuspb.GetImportStateResponse{State: commonpb.ImportState_ImportFailed}, nil, false},
		{"OtherReason", response(0, 2100, "parse job id failed"), nil, false},
		{"OtherCode", response(0, 1100, missing), nil, false},
		{"TransportError", response(0, 2101, missing), context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := NewMockMilvusServiceClient(t)
				call := srv.EXPECT().GetImportState(mock.Anything, &milvuspb.GetImportStateRequest{Task: 42}).
					Return(tc.resp, tc.rpcErr)
				if tc.missing {
					call.Once()
				}
				client := &GrpcClient{srv: srv}
				_, err := client.GetBulkInsertState(t.Context(), 42)
				require.Error(t, err)
				assert.Equal(t, tc.missing, errors.Is(err, ErrImportJobNotFound))
			})
		})
	}
}

func TestGrpcClient_BulkInsert(t *testing.T) {
	t.Run("UnavailableDoesNotRepeatSubmission", func(t *testing.T) {
		srv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: srv}
		attempts := 0
		srv.EXPECT().Import(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, req *milvuspb.ImportRequest, opts ...grpc.CallOption) (*milvuspb.ImportResponse, error) {
				interceptor := grpcretry.UnaryClientInterceptor(grpcretry.WithMax(3))
				err := interceptor(ctx, "Import", req, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					attempts++
					return status.Error(codes.Unavailable, "reply lost")
				}, opts...)
				return nil, err
			},
		)
		_, err := cli.BulkInsert(t.Context(), GrpcBulkInsertInput{DisableRetry: true})
		assert.Error(t, err)
		assert.Equal(t, 1, attempts)
	})

	t.Run("DefaultRetriesUnavailable", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := NewMockMilvusServiceClient(t)
			cli := &GrpcClient{srv: srv}
			attempts := 0
			srv.EXPECT().Import(mock.Anything, mock.Anything).RunAndReturn(
				func(ctx context.Context, req *milvuspb.ImportRequest, opts ...grpc.CallOption) (*milvuspb.ImportResponse, error) {
					interceptor := grpcretry.UnaryClientInterceptor(grpcretry.WithMax(3))
					err := interceptor(ctx, "Import", req, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
						attempts++
						if attempts == 1 {
							return status.Error(codes.Unavailable, "temporarily unavailable")
						}
						return nil
					}, opts...)
					return &milvuspb.ImportResponse{Status: &commonpb.Status{}, Tasks: []int64{42}}, err
				},
			)
			id, err := cli.BulkInsert(t.Context(), GrpcBulkInsertInput{})
			require.NoError(t, err)
			assert.EqualValues(t, 42, id)
			assert.Equal(t, 2, attempts)
		})
	})
}

func TestGrpcAuth(t *testing.T) {
	got := grpcAuth("username", "password")
	assert.Equal(t, "dXNlcm5hbWU6cGFzc3dvcmQ=", got)

	got = grpcAuth("", "")
	assert.Equal(t, "", got)
}

func TestTransCred(t *testing.T) {
	t.Run("Disabled", func(t *testing.T) {
		cred, err := transCred(&cfg.MilvusGrpcConfig{TLSMode: param.Value[string]{Val: cfg.TLSDisabled}})
		assert.NoError(t, err)
		assert.Equal(t, insecure.NewCredentials(), cred)
	})

	t.Run("Server", func(t *testing.T) {
		cred, err := transCred(&cfg.MilvusGrpcConfig{TLSMode: param.Value[string]{Val: cfg.TLSServer}})
		assert.NoError(t, err)
		assert.NotNil(t, cred)
	})

	// v1 quietly fell back to server TLS when the mutual key pair was missing
	// or unreadable. Configuration validation rules out a missing pair, and an
	// unreadable one is an error rather than a weaker connection.
	t.Run("MutualWithUnreadableKeyPair", func(t *testing.T) {
		cred, err := transCred(&cfg.MilvusGrpcConfig{
			TLSMode:      param.Value[string]{Val: cfg.TLSMutual},
			MTLSCertPath: param.Value[string]{Val: "/no/such/cert.pem"},
			MTLSKeyPath:  param.Value[string]{Val: "/no/such/key.pem"},
		})
		assert.Error(t, err)
		assert.Nil(t, cred)
	})
}

func TestStatusOk(t *testing.T) {
	// Both Code and ErrorCode are 0 (ErrorCode defaults to 0)
	assert.True(t, statusOk(&commonpb.Status{Code: 0}))

	// Code is 0 but ErrorCode is not 0
	assert.False(t, statusOk(&commonpb.Status{Code: 0, ErrorCode: commonpb.ErrorCode_UnexpectedError})) //nolint:staticcheck // SA1019: testing legacy ErrorCode handling

	// Code is not 0 but ErrorCode is 0
	assert.False(t, statusOk(&commonpb.Status{Code: 1, ErrorCode: commonpb.ErrorCode_Success})) //nolint:staticcheck // SA1019: testing legacy ErrorCode handling

	// Both Code and ErrorCode are not 0
	assert.False(t, statusOk(&commonpb.Status{Code: 1, ErrorCode: commonpb.ErrorCode_UnexpectedError})) //nolint:staticcheck // SA1019: testing legacy ErrorCode handling
}

func TestCheckResponse(t *testing.T) {
	// err is not nil
	assert.Error(t, checkResponse(&commonpb.Status{Code: 0}, errors.New("some error")))

	// status is not ok - Code is not 0
	assert.Error(t, checkResponse(&commonpb.Status{Code: 1}, nil))
	assert.Error(t, checkResponse(&milvuspb.ShowCollectionsResponse{Status: &commonpb.Status{Code: 1}}, nil))

	// status is not ok - ErrorCode is not 0 (legacy check)
	assert.Error(t, checkResponse(&commonpb.Status{Code: 0, ErrorCode: commonpb.ErrorCode_UnexpectedError}, nil))                                            //nolint:staticcheck // SA1019: testing legacy ErrorCode handling
	assert.Error(t, checkResponse(&milvuspb.ShowCollectionsResponse{Status: &commonpb.Status{Code: 0, ErrorCode: commonpb.ErrorCode_UnexpectedError}}, nil)) //nolint:staticcheck // SA1019: testing legacy ErrorCode handling

	// status is ok
	assert.NoError(t, checkResponse(&commonpb.Status{Code: 0}, nil))
	assert.NoError(t, checkResponse(&milvuspb.ShowCollectionsResponse{Status: &commonpb.Status{Code: 0}}, nil))
}

func TestIsRateLimitError(t *testing.T) {
	assert.False(t, isRateLimitError(errors.New("some error")))
	assert.False(t, isRateLimitError(nil))
	assert.False(t, isRateLimitError(errors.New("rate limit")))
	assert.True(t, isRateLimitError(errors.New("rate limit exceeded[rate=1]")))
}

func TestGrpcClient_newCtx(t *testing.T) {
	t.Run("Normal", func(t *testing.T) {
		cli := &GrpcClient{auth: "auth", identifier: "identifier"}
		ctx := cli.newCtx(context.Background())
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"auth"}, md.Get(_authorizationHeader))
		assert.Equal(t, []string{"identifier"}, md.Get(_identifierHeader))
	})

	t.Run("SetMultipleTimes", func(t *testing.T) {
		cli := &GrpcClient{auth: "auth", identifier: "identifier"}
		ctx := cli.newCtx(context.Background())
		ctx = cli.newCtx(ctx)
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"auth"}, md.Get(_authorizationHeader))
		assert.Equal(t, []string{"identifier"}, md.Get(_identifierHeader))
	})
}

func TestGrpcClient_newCtxWithDB(t *testing.T) {
	t.Run("Normal", func(t *testing.T) {
		cli := &GrpcClient{}
		ctx := cli.newCtxWithDB(context.Background(), "db")
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"db"}, md.Get(_databaseHeader))
	})

	t.Run("SetMultipleTimes", func(t *testing.T) {
		cli := &GrpcClient{}
		ctx := cli.newCtxWithDB(context.Background(), "db")
		ctx = cli.newCtxWithDB(ctx, "db2")
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		assert.Equal(t, []string{"db2"}, md.Get(_databaseHeader))
	})
}

func TestFeatureConstraints(t *testing.T) {
	tests := []struct {
		name    string
		flag    FeatureFlag
		version string
		want    bool
	}{
		{"ReplicateMessage2.5.0", ReplicateMessage, "2.5.0", true},
		{"ReplicateMessage2.5.6", ReplicateMessage, "2.5.6", true},
		{"ReplicateMessage2.5.99", ReplicateMessage, "2.5.99", true},
		{"ReplicateMessage2.4.9", ReplicateMessage, "2.4.9", false},
		{"ReplicateMessage2.6.0", ReplicateMessage, "2.6.0", false},
		{"ReplicateMessage2.6.9", ReplicateMessage, "2.6.9", false},
		{"ReplicateMessage2.7.0", ReplicateMessage, "2.7.0", false},
		{"Snapshot2.6.20", Snapshot, "2.6.20", false},
		{"Snapshot2.7.0", Snapshot, "2.7.0", false},
		{"Snapshot3.0.0", Snapshot, "3.0.0", true},
		{"Snapshot3.0.0RC", Snapshot, "3.0.0-rc1", true},
		{"Snapshot3.1.0", Snapshot, "3.1.0", true},
		{"ReplicateConfiguration2.5.99", ReplicateConfiguration, "2.5.99", false},
		{"ReplicateConfiguration2.6.16", ReplicateConfiguration, "2.6.16", false},
		{"ReplicateConfiguration2.6.17", ReplicateConfiguration, "2.6.17", true},
		{"ReplicateConfiguration2.6.28", ReplicateConfiguration, "2.6.28", true},
		{"ReplicateConfiguration3.0.0", ReplicateConfiguration, "3.0.0", true},
	}

	constraintsByFlag := make(map[FeatureFlag]*semver.Constraints, len(_featureTuples))
	for _, tuple := range _featureTuples {
		constraintsByFlag[tuple.Flag] = tuple.Constraints
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			constraints := constraintsByFlag[tt.flag]
			require.NotNil(t, constraints, "%s not found in _featureTuples", tt.flag)
			ver, err := semver.NewVersion(tt.version)
			require.NoError(t, err)
			assert.Equal(t, tt.want, constraints.Check(ver))
		})
	}
}

// Real strings observed from a Zilliz Cloud instance: Connect reports the product
// description, GetVersion reports an internal build tag whose branch could not be resolved
// at build time and therefore reads "unknown".
const (
	_cloudDesc     = "Zilliz Cloud Vector Database(Compatible with Milvus 2.6)"
	_cloudBuildTag = "unknown-20260608-7ea6e3526"
)

func TestGrpcClient_parseVersionForFeature(t *testing.T) {
	tests := []struct {
		name     string
		versions []string
		want     string
	}{
		// Exact release versions.
		{"Release2.6.5", []string{"2.6.5"}, "2.6.5"},
		{"Release2.6.11", []string{"2.6.11"}, "2.6.11"},

		// Leading "v" prefix stripped (e.g. "v2.2.16").
		{"VPrefixV2.2.16", []string{"v2.2.16"}, "2.2.16"},
		{"VPrefixV2.5.20", []string{"v2.5.20"}, "2.5.20"},

		// Four-part versions collapse to their release base.
		{"FourPartGpuBeta", []string{"v2.4.0.1-gpu-beta"}, "2.4.0"},
		{"FourPartHotfix", []string{"2.3.22.6"}, "2.3.22"},
		{"FourPartHotfixNewer", []string{"2.6.5.3"}, "2.6.5"},

		// Dev build tags resolve to the head of their MAJOR.MINOR line rather than a 0-patch prerelease.
		{"DevTag2.6", []string{"2.6-20260404-31fb3fc"}, "2.6.9999"},
		{"DevTag2.5", []string{"2.5-20260404-31fb3fc"}, "2.5.9999"},

		// Zilliz Cloud product description alongside an unversioned build tag.
		{"CloudDescAndUnknownTag", []string{_cloudDesc, _cloudBuildTag}, "2.6.9999"},
		{"CloudDescWithProductVersion", []string{"Zilliz Cloud 3.0 Vector Database(Compatible with Milvus 2.5)"}, "2.5.9999"},

		// An exact release wins over an embedded version regardless of order.
		{"ReleaseBeatsDescription", []string{_cloudDesc, "2.6.10"}, "2.6.10"},
		{"ReleaseBeatsDescriptionReversed", []string{"2.6.10", _cloudDesc}, "2.6.10"},

		// Internal PoC tags naming a base release keep that exact patch.
		{"PocTagExactPatch", []string{"poc_2.6.17-20260824-5d93a6d13"}, "2.6.17"},

		// Unversioned build tags and empty strings fall back to _latestDevVersion.
		{"UnknownBranchTag", []string{_cloudBuildTag}, "99.0.0"},
		{"MasterTag", []string{"master-20260226-abcdef"}, "99.0.0"},
		{"Empty", []string{""}, "99.0.0"},
		{"AllEmpty", []string{"", ""}, "99.0.0"},
	}

	cli := &GrpcClient{logger: zap.NewNop()}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sem := cli.parseVersionForFeature(tt.versions...)
			assert.Equal(t, tt.want, sem.String())
		})
	}
}

func TestEmbeddedVersion(t *testing.T) {
	tests := []struct {
		name    string
		version string
		want    string
	}{
		{"MinorOnlyResolvesToHeadOfLine", "2.6-20260404-31fb3fc", "2.6.9999"},
		{"DescriptionMinorOnly", _cloudDesc, "2.6.9999"},
		{"DescriptionWithPatchKeepsPatch", "Zilliz Cloud Vector Database(Compatible with Milvus 2.5.8)", "2.5.8"},
		{"NoSeparatorBeforeVersion", "milvus2.6", "2.6.9999"},
		{"PocTagResolvesToBaseRelease", "poc_2.6.17-20260824-5d93a6d13", "2.6.17"},
		{"PrefixWordsBeforeVersion", "poc_dev_2.6-20260824-5d93a6d13", "2.6.9999"},
		{"ProductVersionBeforeMilvusIgnored", "Zilliz Cloud 3.0 Vector Database(Compatible with Milvus 2.5)", "2.5.9999"},
		// The version attributed to Milvus wins even over an earlier marketing name that
		// carries a patch level: only the number after "Milvus" describes the server.
		{"AttributedMinorBeatsEarlierPatch", "Zilliz Cloud 3.0.5(Compatible with Milvus 2.5)", "2.5.9999"},
		// Without attribution the full version outranks an earlier bare MAJOR.MINOR.
		{"PatchVersionPreferredOverBareMinor", "2.6 line build 2.6.17-20260824-5d93a6d13", "2.6.17"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sem, ok := embeddedVersion(tt.version)
			require.True(t, ok)
			assert.Equal(t, tt.want, sem.String())
		})
	}

	t.Run("NoVersionAtAll", func(t *testing.T) {
		for _, ver := range []string{_cloudBuildTag, "master-20260226-abcdef", "poc_unknown-20260824-5d93a6d13", ""} {
			_, ok := embeddedVersion(ver)
			assert.False(t, ok, ver)
		}
	})
}

func TestGrpcClient_GetVersion(t *testing.T) {
	t.Run("ConnectVersionValid", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, serverVersion: "2.5.0", logger: log.L()}

		ver, err := cli.GetVersion(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, "2.5.0", ver)
	})

	t.Run("ConnectVersionInvalidFallsBackToRPC", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, serverVersion: "", logger: log.L()}

		mockSrv.EXPECT().GetVersion(mock.Anything, mock.Anything).Return(&milvuspb.GetVersionResponse{
			Status:  &commonpb.Status{Code: 0},
			Version: "2.6.0",
		}, nil)

		ver, err := cli.GetVersion(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, "2.6.0", ver)
	})

	t.Run("BothInvalid", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, serverVersion: "", logger: log.L()}

		mockSrv.EXPECT().GetVersion(mock.Anything, mock.Anything).Return(nil, errors.New("rpc error"))

		_, err := cli.GetVersion(context.Background())
		assert.Error(t, err)
	})
}

func TestGrpcClient_HasCollectionByID(t *testing.T) {
	t.Run("SendsAuthMetadata", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, auth: "auth", identifier: "identifier"}

		mockSrv.EXPECT().DescribeCollection(mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
				md, ok := metadata.FromOutgoingContext(ctx)
				assert.True(t, ok)
				assert.Equal(t, []string{"auth"}, md.Get(_authorizationHeader))
				assert.Equal(t, []string{"identifier"}, md.Get(_identifierHeader))
				assert.Equal(t, int64(42), req.GetCollectionID())
				return &milvuspb.DescribeCollectionResponse{Status: &commonpb.Status{Code: 0}}, nil
			})

		has, err := cli.HasCollectionByID(context.Background(), 42)
		assert.NoError(t, err)
		assert.True(t, has)
	})

	t.Run("NewServerErrorCodeReadsAbsent", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, auth: "auth"}

		mockSrv.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status: &commonpb.Status{Code: _collectionNotFoundCode, Reason: "collection not found"},
		}, nil)

		has, err := cli.HasCollectionByID(context.Background(), 42)
		assert.NoError(t, err)
		assert.False(t, has)
	})

	t.Run("LegacyErrorCodeReadsAbsent", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, auth: "auth"}

		mockSrv.EXPECT().DescribeCollection(mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_CollectionNotExists}, //nolint:staticcheck // SA1019: testing legacy ErrorCode handling
		}, nil)

		has, err := cli.HasCollectionByID(context.Background(), 42)
		assert.NoError(t, err)
		assert.False(t, has)
	})
}

func TestGrpcClient_ListIndex(t *testing.T) {
	t.Run("IndexNotExist", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv}

		// Some Milvus versions return IndexNotExist error code when collection has no index
		mockSrv.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&milvuspb.DescribeIndexResponse{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_IndexNotExist}, //nolint:staticcheck // SA1019: testing legacy ErrorCode handling
		}, nil)

		indexes, err := cli.ListIndex(context.Background(), "db", "coll")
		assert.NoError(t, err)
		assert.Nil(t, indexes)
	})
}

// A server without the feature must be refused before any RPC goes out, so the mock is created
// with no expectations — reaching the wire would fail the test.
func TestGrpcClient_SnapshotUnsupported(t *testing.T) {
	ctx := context.Background()

	t.Run("CreateSnapshot", func(t *testing.T) {
		cli := &GrpcClient{srv: NewMockMilvusServiceClient(t), flags: 0}
		assert.ErrorIs(t, cli.CreateSnapshot(ctx, "db", "coll", "snap", 0), errSnapshotUnsupported)
	})

	t.Run("DropSnapshot", func(t *testing.T) {
		cli := &GrpcClient{srv: NewMockMilvusServiceClient(t), flags: 0}
		assert.ErrorIs(t, cli.DropSnapshot(ctx, "db", "coll", "snap"), errSnapshotUnsupported)
	})

	t.Run("DescribeSnapshot", func(t *testing.T) {
		cli := &GrpcClient{srv: NewMockMilvusServiceClient(t), flags: 0}
		resp, err := cli.DescribeSnapshot(ctx, "db", "coll", "snap")
		assert.ErrorIs(t, err, errSnapshotUnsupported)
		assert.Nil(t, resp)
	})

	t.Run("RestoreExternalSnapshot", func(t *testing.T) {
		cli := &GrpcClient{srv: NewMockMilvusServiceClient(t), flags: 0}
		jobID, err := cli.RestoreExternalSnapshot(ctx, RestoreExternalSnapshotInput{DB: "db", TargetCollectionName: "coll"})
		assert.ErrorIs(t, err, errSnapshotUnsupported)
		assert.Zero(t, jobID)
	})

	t.Run("GetRestoreSnapshotState", func(t *testing.T) {
		cli := &GrpcClient{srv: NewMockMilvusServiceClient(t), flags: 0}
		info, err := cli.GetRestoreSnapshotState(ctx, 42)
		assert.ErrorIs(t, err, errSnapshotUnsupported)
		assert.Nil(t, info)
	})
}

func TestGrpcClient_CreateSnapshot(t *testing.T) {
	t.Run("Success", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, flags: Snapshot}

		var got *milvuspb.CreateSnapshotRequest
		mockSrv.EXPECT().CreateSnapshot(mock.Anything, mock.Anything).
			Run(func(_ context.Context, in *milvuspb.CreateSnapshotRequest, _ ...grpc.CallOption) { got = in }).
			Return(&commonpb.Status{Code: 0}, nil)

		require.NoError(t, cli.CreateSnapshot(context.Background(), "db", "coll", "snap", 90*time.Minute))
		assert.Equal(t, "coll", got.GetCollectionName())
		assert.Equal(t, "snap", got.GetName())
		assert.EqualValues(t, 5400, got.GetCompactionProtectionSeconds())
	})
}

func TestGrpcClient_DropSnapshot(t *testing.T) {
	// DataCoord releases the export's pin on its own reconcile tick, so the first drop
	// after a job completes can still be refused.
	t.Run("RetriesUntilPinReleased", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			mockSrv := NewMockMilvusServiceClient(t)
			cli := &GrpcClient{srv: mockSrv, flags: Snapshot}

			mockSrv.EXPECT().DropSnapshot(mock.Anything, mock.Anything).
				Return(&commonpb.Status{Code: 1, Reason: "snapshot is pinned"}, nil).Once()
			mockSrv.EXPECT().DropSnapshot(mock.Anything, mock.Anything).
				Return(&commonpb.Status{Code: 0}, nil).Once()

			require.NoError(t, cli.DropSnapshot(t.Context(), "db", "coll", "snap"))
		})
	})

	t.Run("GivesUpWhenContextEnds", func(t *testing.T) {
		mockSrv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: mockSrv, flags: Snapshot}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// End the context on the first refusal so the test does not wait out the backoff.
		mockSrv.EXPECT().DropSnapshot(mock.Anything, mock.Anything).
			Run(func(_ context.Context, _ *milvuspb.DropSnapshotRequest, _ ...grpc.CallOption) { cancel() }).
			Return(&commonpb.Status{Code: 1, Reason: "snapshot is pinned"}, nil)

		err := cli.DropSnapshot(ctx, "db", "coll", "snap")
		assert.ErrorContains(t, err, "snapshot is pinned")
	})
}

func TestGrpcClient_RestoreExternalSnapshot(t *testing.T) {
	t.Run("UnavailableDoesNotRepeatSubmission", func(t *testing.T) {
		srv := NewMockMilvusServiceClient(t)
		cli := &GrpcClient{srv: srv, flags: Snapshot}
		attempts := 0
		srv.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.RestoreExternalSnapshotRequest, opts ...grpc.CallOption) (*milvuspb.RestoreExternalSnapshotResponse, error) {
			interceptor := grpcretry.UnaryClientInterceptor(grpcretry.WithMax(3))
			err := interceptor(ctx, "RestoreExternalSnapshot", req, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				attempts++
				return status.Error(codes.Unavailable, "reply lost")
			}, opts...)
			return nil, err
		})
		_, err := cli.RestoreExternalSnapshot(t.Context(), RestoreExternalSnapshotInput{DisableRetry: true})
		assert.Error(t, err)
		assert.Equal(t, 1, attempts)
	})

	t.Run("DefaultRetriesUnavailable", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srv := NewMockMilvusServiceClient(t)
			cli := &GrpcClient{srv: srv, flags: Snapshot}
			attempts := 0
			srv.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.RestoreExternalSnapshotRequest, opts ...grpc.CallOption) (*milvuspb.RestoreExternalSnapshotResponse, error) {
				interceptor := grpcretry.UnaryClientInterceptor(grpcretry.WithMax(3))
				err := interceptor(ctx, "RestoreExternalSnapshot", req, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
					attempts++
					if attempts == 1 {
						return status.Error(codes.Unavailable, "temporarily unavailable")
					}
					return nil
				}, opts...)
				return &milvuspb.RestoreExternalSnapshotResponse{Status: &commonpb.Status{}, JobId: 9002}, err
			})
			id, err := cli.RestoreExternalSnapshot(t.Context(), RestoreExternalSnapshotInput{})
			assert.NoError(t, err)
			assert.EqualValues(t, 9002, id)
			assert.Equal(t, 2, attempts)
		})
	})
}

func TestGrpcClient_GetRestoreSnapshotState(t *testing.T) {
	for _, tc := range []struct {
		name string
		id   int64
	}{{"OmittedID", 0}, {"MismatchedID", 9003}} {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewMockMilvusServiceClient(t)
			cli := &GrpcClient{srv: srv, flags: Snapshot}
			srv.EXPECT().GetRestoreSnapshotState(mock.Anything, mock.Anything).Return(&milvuspb.GetRestoreSnapshotStateResponse{Status: &commonpb.Status{}, Info: &milvuspb.RestoreSnapshotInfo{JobId: tc.id, State: milvuspb.RestoreSnapshotState_RestoreSnapshotFailed}}, nil)
			info, err := cli.GetRestoreSnapshotState(t.Context(), 9002)
			if tc.id == 0 {
				assert.NoError(t, err)
				assert.NotNil(t, info)
			} else {
				assert.ErrorContains(t, err, "received job 9003")
				assert.Nil(t, info)
			}
		})
	}
}

func TestGrpcClient_ReplicateReadTimeout(t *testing.T) {
	reads := []struct {
		name string
		call func(t *testing.T, cli *GrpcClient, srv *MockMilvusServiceClient, onCall func(context.Context) error) error
	}{
		{
			name: "GetReplicateConfiguration",
			call: func(t *testing.T, cli *GrpcClient, srv *MockMilvusServiceClient, onCall func(context.Context) error) error {
				srv.EXPECT().GetReplicateConfiguration(mock.Anything, mock.Anything).
					RunAndReturn(func(ctx context.Context, _ *milvuspb.GetReplicateConfigurationRequest, _ ...grpc.CallOption) (*milvuspb.GetReplicateConfigurationResponse, error) {
						if err := onCall(ctx); err != nil {
							return nil, err
						}
						return &milvuspb.GetReplicateConfigurationResponse{Status: &commonpb.Status{Code: 0}}, nil
					})
				_, err := cli.GetReplicateConfiguration(t.Context())
				return err
			},
		},
		{
			name: "GetReplicateInfo",
			call: func(t *testing.T, cli *GrpcClient, srv *MockMilvusServiceClient, onCall func(context.Context) error) error {
				srv.EXPECT().GetReplicateInfo(mock.Anything, mock.Anything).
					RunAndReturn(func(ctx context.Context, _ *milvuspb.GetReplicateInfoRequest, _ ...grpc.CallOption) (*milvuspb.GetReplicateInfoResponse, error) {
						if err := onCall(ctx); err != nil {
							return nil, err
						}
						return &milvuspb.GetReplicateInfoResponse{}, nil
					})
				_, err := cli.GetReplicateInfo(t.Context(), "source", "by-dev-rootcoord-dml_0")
				return err
			},
		},
	}

	for _, r := range reads {
		t.Run(r.name, func(t *testing.T) {
			t.Run("RequestCtxCarriesDeadline", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv := NewMockMilvusServiceClient(t)
					cli := &GrpcClient{srv: srv}

					var gotDeadline time.Time
					var gotOK bool
					err := r.call(t, cli, srv, func(ctx context.Context) error {
						gotDeadline, gotOK = ctx.Deadline()
						return nil
					})
					require.NoError(t, err)
					require.True(t, gotOK, "replicate read must carry a deadline")
					assert.Equal(t, replicateReadTimeout, time.Until(gotDeadline))
				})
			})

			t.Run("OwnTimeoutExplained", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv := NewMockMilvusServiceClient(t)
					cli := &GrpcClient{srv: srv}

					// Behave like a real gRPC call on an unconfigured cluster: block
					// until the request context ends, then fail with its error.
					err := r.call(t, cli, srv, func(ctx context.Context) error {
						<-ctx.Done()
						return status.FromContextError(ctx.Err()).Err()
					})
					require.Error(t, err)
					assert.Contains(t, err.Error(), "never been given a replicate configuration")
				})
			})

			t.Run("ServerDeadlineExceededNotAnnotated", func(t *testing.T) {
				srv := NewMockMilvusServiceClient(t)
				cli := &GrpcClient{srv: srv}

				// A DEADLINE_EXCEEDED produced server-side, while our own timeout has
				// not fired, is not ours to explain.
				err := r.call(t, cli, srv, func(context.Context) error {
					return status.Error(codes.DeadlineExceeded, "server-side deadline")
				})
				require.Error(t, err)
				assert.NotContains(t, err.Error(), "never been given a replicate configuration")
			})
		})
	}
}

func TestGrpcClient_AIMDRateLimitedOperations(t *testing.T) {
	rateLimitedStatus := &commonpb.Status{Code: 8, Reason: "rate limit exceeded[rate=1]"}
	fatalStatus := &commonpb.Status{Code: 100, Reason: "collection not found"}
	okStatus := &commonpb.Status{Code: 0}

	ops := []struct {
		name string
		run  func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error)
	}{
		{
			name: "CreateDatabase",
			run: func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error) {
				calls := 0
				srv.EXPECT().CreateDatabase(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, *milvuspb.CreateDatabaseRequest, ...grpc.CallOption) (*commonpb.Status, error) {
						s := statuses[calls]
						calls++
						return s, nil
					},
				)
				return calls, cli.CreateDatabase(ctx, "db1")
			},
		},
		{
			name: "Flush",
			run: func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error) {
				calls := 0
				srv.EXPECT().Flush(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, *milvuspb.FlushRequest, ...grpc.CallOption) (*milvuspb.FlushResponse, error) {
						s := statuses[calls]
						calls++
						return &milvuspb.FlushResponse{Status: s}, nil
					},
				)
				_, err := cli.Flush(ctx, "db1", "coll1")
				return calls, err
			},
		},
		{
			name: "CreateCollection",
			run: func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error) {
				calls := 0
				srv.EXPECT().CreateCollection(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, *milvuspb.CreateCollectionRequest, ...grpc.CallOption) (*commonpb.Status, error) {
						s := statuses[calls]
						calls++
						return s, nil
					},
				)
				return calls, cli.CreateCollection(ctx, CreateCollectionInput{DB: "db1", Schema: &schemapb.CollectionSchema{Name: "coll1"}})
			},
		},
		{
			name: "CreatePartition",
			run: func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error) {
				calls := 0
				srv.EXPECT().CreatePartition(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, *milvuspb.CreatePartitionRequest, ...grpc.CallOption) (*commonpb.Status, error) {
						s := statuses[calls]
						calls++
						return s, nil
					},
				)
				return calls, cli.CreatePartition(ctx, "db1", "coll1", "p1")
			},
		},
		{
			name: "CreateIndex",
			run: func(ctx context.Context, cli *GrpcClient, srv *MockMilvusServiceClient, statuses []*commonpb.Status) (int, error) {
				calls := 0
				srv.EXPECT().CreateIndex(mock.Anything, mock.Anything).RunAndReturn(
					func(context.Context, *milvuspb.CreateIndexRequest, ...grpc.CallOption) (*commonpb.Status, error) {
						s := statuses[calls]
						calls++
						return s, nil
					},
				)
				return calls, cli.CreateIndex(ctx, CreateIndexInput{DB: "db1", CollectionName: "coll1", FieldName: "f1", IndexName: "idx1"})
			},
		},
	}

	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			t.Run("RetriesOnRateLimit", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv := NewMockMilvusServiceClient(t)
					cli := &GrpcClient{srv: srv, logger: zap.NewNop(), limiters: newLimiters(), flags: MultiDatabase}

					seq := []*commonpb.Status{rateLimitedStatus, rateLimitedStatus, okStatus}
					_, err := op.run(t.Context(), cli, srv, seq)
					require.NoError(t, err)
					srv.AssertNumberOfCalls(t, op.name, 3)
				})
			})

			t.Run("FailsFastOnNonRateLimitError", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv := NewMockMilvusServiceClient(t)
					cli := &GrpcClient{srv: srv, logger: zap.NewNop(), limiters: newLimiters(), flags: MultiDatabase}

					seq := []*commonpb.Status{fatalStatus}
					_, err := op.run(t.Context(), cli, srv, seq)
					require.ErrorContains(t, err, "collection not found")
					srv.AssertNumberOfCalls(t, op.name, 1)
				})
			})
		})
	}
}
