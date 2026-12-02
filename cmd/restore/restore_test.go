package restore

import (
	"bytes"
	"io"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/cmd/root"
	"github.com/zilliztech/milvus-backup/core/restore"
)

// The deprecated --use_v2_restore still parses: an old command line gets the
// deprecation notice and runs, instead of being rejected.
func TestNewCmd_DeprecatedUseV2Restore(t *testing.T) {
	cmd := NewCmd(&root.Options{})
	cmd.SetArgs([]string{"--use_v2_restore"})
	// Cobra routes the pflag deprecation notice through its out writer.
	outBuf := &bytes.Buffer{}
	cmd.SetOut(outBuf)
	cmd.SetErr(io.Discard)

	err := cmd.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "backup name is required")
	assert.Contains(t, outBuf.String(), "--use_v2_restore has been deprecated")
}

func TestOptions_toOption(t *testing.T) {
	t.Run("StrategyAsGiven", func(t *testing.T) {
		var o options
		o.strategy = "per_seg"
		option, err := o.toOption()
		require.NoError(t, err)
		assert.Equal(t, restore.StrategyPerSeg, option.Strategy)
	})

	t.Run("DeprecatedBoolMapsToMergedSeg", func(t *testing.T) {
		var o options
		o.useV2Restore = true
		option, err := o.toOption()
		require.NoError(t, err)
		assert.Equal(t, restore.StrategyMergedSeg, option.Strategy)
	})

	t.Run("ExplicitStrategyWinsOverDeprecatedBool", func(t *testing.T) {
		var o options
		o.strategy = "per_seg"
		o.useV2Restore = true
		option, err := o.toOption()
		require.NoError(t, err)
		assert.Equal(t, restore.StrategyPerSeg, option.Strategy)
	})

	t.Run("NeitherSetIsAuto", func(t *testing.T) {
		var o options
		option, err := o.toOption()
		require.NoError(t, err)
		assert.Equal(t, restore.StrategyAuto, option.Strategy)
	})

	t.Run("ParsesSecondaryTokens", func(t *testing.T) {
		var o options
		cmd := &cobra.Command{}
		o.addFlags(cmd)
		require.NoError(t, cmd.Flags().Parse([]string{
			"--secondary", "http://10.0.0.2:19530,user:password",
			"--secondary", "http://10.0.0.3:19530,raw,api,token",
			"--secondary", "http://10.0.0.4:19530",
		}))
		option, err := o.toOption()
		require.NoError(t, err)
		assert.Equal(t, []restore.Secondary{
			{Address: "http://10.0.0.2:19530", Token: "user:password"},
			{Address: "http://10.0.0.3:19530", Token: "raw,api,token"},
			{Address: "http://10.0.0.4:19530"},
		}, option.Secondaries)
	})
}

func TestOptions_validate(t *testing.T) {
	t.Run("Valid", func(t *testing.T) {
		var o options
		o.backupName = "backup"
		assert.NoError(t, o.validate())
	})

	t.Run("BackupNameEmpty", func(t *testing.T) {
		var o options
		assert.Error(t, o.validate())
	})

	t.Run("DropAndNotCreate", func(t *testing.T) {
		o := options{backupName: "backup", dropExistCollection: true, skipCreateCollection: true}
		assert.Error(t, o.validate())
	})

	t.Run("ConflictingRenameFlags", func(t *testing.T) {
		o := options{backupName: "backup", renameSuffix: "suffix", renameCollectionNames: "rename"}
		assert.Error(t, o.validate())
	})

	t.Run("RejectsInvalidSecondariesWithoutLeakingTokens", func(t *testing.T) {
		tests := []struct {
			name  string
			value string
			want  string
		}{
			{name: "MissingAddress", value: ",secret-token", want: "address is required"},
			{name: "InvalidAddress", value: "10.0.0.2:19530,secret-token", want: "invalid secondary address"},
			{name: "EmptyToken", value: "http://10.0.0.2:19530,", want: "token must not be empty"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				o := options{backupName: "backup", secondaries: []string{tt.value}}
				err := o.validate()
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.want)
				assert.NotContains(t, err.Error(), "secret-token")
			})
		}
	})
}
