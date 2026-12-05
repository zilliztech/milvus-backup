package backup

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultName(t *testing.T) {
	ti := time.Unix(100, 100)
	name := DefaultName(ti)
	assert.Equal(t, "backup_1970_01_01_00_01_40_100", name)
}

func TestParseStrategy(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		want        Strategy
		wantErr     bool
		errContains string
	}{
		{name: "Empty", input: "", want: StrategyAuto},
		{name: "MetaOnly", input: "meta_only", want: StrategyMetaOnly},
		{name: "SnapshotIsNotAStrategy", input: "snapshot", wantErr: true, errContains: "--format=snapshot"},
		{name: "Invalid", input: "invalid", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseStrategy(tt.input)
			if tt.wantErr {
				require.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseFormat(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    Format
		wantErr bool
	}{
		{name: "Empty", input: "", want: FormatAuto},
		{name: "Auto", input: "auto", want: FormatAuto},
		{name: "Binlog", input: "binlog", want: FormatBinlog},
		{name: "Snapshot", input: "snapshot", want: FormatSnapshot},
		{name: "Invalid", input: "invalid", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseFormat(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValidateName(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{name: "Valid", input: "backup"},
		{name: "Empty", input: "", wantErr: true},
		{name: "Whitespace", input: "backup ", wantErr: true},
		{name: "Length", input: strings.Repeat("a", 129), wantErr: true},
		{name: "StartWithNumber", input: "1backup", wantErr: true},
		{name: "SpecialChar", input: "backup!", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateName(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}
