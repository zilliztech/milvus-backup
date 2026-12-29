package create

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/backup"
)

func TestExpandPreset(t *testing.T) {
	tests := []struct {
		name    string
		preset  string
		in      backup.Option
		want    backup.Option
		wantErr string
	}{
		{
			"SecondaryOverridesConflictingFlags", "secondary",
			backup.Option{Format: backup.FormatSnapshot, Strategy: backup.StrategySerialFlush},
			backup.Option{BackupRBAC: true, BackupIndexExtra: true, Format: backup.FormatBinlog, Strategy: backup.StrategyBulkFlush}, "",
		},
		{
			"ArchiveDefaults", "archive",
			backup.Option{},
			backup.Option{BackupRBAC: true, Format: backup.FormatBinlog, Strategy: backup.StrategyAuto}, "",
		},
		{
			"ArchiveOverridesFormatPreservesStrategyAndIndexExtra", "archive",
			backup.Option{Format: backup.FormatSnapshot, Strategy: backup.StrategySerialFlush, BackupIndexExtra: true},
			backup.Option{BackupRBAC: true, BackupIndexExtra: true, Format: backup.FormatBinlog, Strategy: backup.StrategySerialFlush}, "",
		},
		{
			"CloneDefaults", "clone",
			backup.Option{},
			backup.Option{BackupRBAC: true, Format: backup.FormatAuto, Strategy: backup.StrategyAuto}, "",
		},
		{
			"CloneForcesRBACOnly", "clone",
			backup.Option{Format: backup.FormatSnapshot, Strategy: backup.StrategySkipFlush, BackupIndexExtra: true},
			backup.Option{BackupRBAC: true, BackupIndexExtra: true, Format: backup.FormatSnapshot, Strategy: backup.StrategySkipFlush}, "",
		},
		{
			"NoPresetIsNoOp", "",
			backup.Option{Strategy: backup.StrategySkipFlush, Format: backup.FormatSnapshot},
			backup.Option{Strategy: backup.StrategySkipFlush, Format: backup.FormatSnapshot}, "",
		},
		{"UnknownPurposeFails", "dr", backup.Option{}, backup.Option{}, "invalid for dr"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt := tt.in
			err := expandPreset(tt.preset, &opt)
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, opt)
		})
	}
}

func TestPresetSummary(t *testing.T) {
	tests := []struct {
		name   string
		preset string
		in     backup.Option
		want   string
	}{
		{"EmptyWithoutPreset", "", backup.Option{}, ""},
		{"NamesExpandedKnobs", "secondary", backup.Option{}, "for=secondary rbac=true format=binlog strategy=bulk_flush index_extra=true"},
		{"ReportsCallerValuesOnClone", "clone", backup.Option{Format: backup.FormatSnapshot}, "for=clone rbac=true format=snapshot strategy=auto index_extra=false"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opt := tt.in
			require.NoError(t, expandPreset(tt.preset, &opt))
			assert.Equal(t, tt.want, presetSummary(tt.preset, opt))
		})
	}
}
