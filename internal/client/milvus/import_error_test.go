package milvus

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestImportLookupError(t *testing.T) {
	const missing = "import job does not exist, jobID=42"

	tests := []struct {
		name        string
		code        int
		message     string
		wantNil     bool
		wantTarget  error
		wantContain string
	}{
		{
			name:    "CodeZero",
			code:    0,
			wantNil: true,
		},
		{
			name:       "MissingJobCode2100",
			code:       2100,
			message:    missing + ": importing data failed",
			wantTarget: ErrImportJobNotFound,
		},
		{
			name:       "MissingJobCode2101",
			code:       2101,
			message:    missing + ": importing data failed on server side",
			wantTarget: ErrImportJobNotFound,
		},
		{
			name:       "MissingJobWithoutSuffix",
			code:       2100,
			message:    missing,
			wantTarget: ErrImportJobNotFound,
		},
		{
			name:        "OtherJobIDNotMissing",
			code:        2101,
			message:     missing + "0",
			wantContain: "code 2101",
		},
		{
			name:        "OtherCodeNotMissing",
			code:        1100,
			message:     missing,
			wantContain: "code 1100",
		},
		{
			name:        "GenericQueryError",
			code:        2100,
			message:     "parse job id failed",
			wantContain: "parse job id failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ImportLookupError("42", tt.code, tt.message)
			if tt.wantNil {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			if tt.wantTarget != nil {
				assert.ErrorIs(t, err, tt.wantTarget)
			} else {
				assert.NotErrorIs(t, err, ErrImportJobNotFound)
			}
			if tt.wantContain != "" {
				assert.Contains(t, err.Error(), tt.wantContain)
			}
		})
	}
}

func TestImportFailure(t *testing.T) {
	tests := []struct {
		name        string
		reason      string
		wantTarget  error
		wantContain string
	}{
		{
			name:       "MissingJobDuringGC",
			reason:     "import job does not exist, jobID=42",
			wantTarget: ErrImportJobNotFound,
		},
		{
			name:        "OtherJobIDInconsistent",
			reason:      "import job does not exist, jobID=420",
			wantContain: "inconsistent failure",
		},
		{
			name:        "RemoteFailureReason",
			reason:      "s3 read failed",
			wantTarget:  ErrRemoteJobFailed,
			wantContain: "s3 read failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ImportFailure("42", tt.reason)
			require.Error(t, err)
			if tt.wantTarget != nil {
				assert.ErrorIs(t, err, tt.wantTarget)
			} else {
				assert.NotErrorIs(t, err, ErrImportJobNotFound)
				assert.NotErrorIs(t, err, ErrRemoteJobFailed)
			}
			if tt.wantContain != "" {
				assert.Contains(t, err.Error(), tt.wantContain)
			}
		})
	}
}
