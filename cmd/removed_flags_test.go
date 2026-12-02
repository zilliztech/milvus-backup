package cmd

import (
	"io"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/cmd/create"
	"github.com/zilliztech/milvus-backup/cmd/get"
	"github.com/zilliztech/milvus-backup/cmd/list"
	"github.com/zilliztech/milvus-backup/cmd/restore"
	"github.com/zilliztech/milvus-backup/cmd/root"
)

// A removed flag must fail before InitGlobalVars or any other command work runs,
// so an outdated command line is answered by the flag that has to change.
func TestNewCmd_RemovedFlags(t *testing.T) {
	tests := []struct {
		name   string
		newCmd func(*root.Options) *cobra.Command
		args   []string
		want   string
	}{
		{name: "CreateColls", newCmd: create.NewCmd, args: []string{"--colls", "coll1"}, want: "--colls was removed in 0.6, use --filter instead"},
		{name: "CreateCollsShorthand", newCmd: create.NewCmd, args: []string{"-c", "coll1"}, want: "--colls was removed in 0.6, use --filter instead"},
		{name: "CreateDatabases", newCmd: create.NewCmd, args: []string{"--databases", "db1"}, want: "--databases was removed in 0.6, use --filter instead"},
		{name: "CreateDatabaseCollections", newCmd: create.NewCmd, args: []string{"--database_collections", `{"db1":[]}`}, want: "--database_collections was removed in 0.6, use --filter instead"},
		{name: "CreateForce", newCmd: create.NewCmd, args: []string{"--force"}, want: "--force was removed in 0.6, use --strategy=skip_flush instead"},
		{name: "CreateMetaOnly", newCmd: create.NewCmd, args: []string{"--meta_only"}, want: "--meta_only was removed in 0.6, use --strategy=meta_only instead"},
		{name: "GetDetail", newCmd: get.NewCmd, args: []string{"--detail"}, want: "--detail was removed in 0.6, get always prints the complete backup info"},
		{name: "GetDetailShorthand", newCmd: get.NewCmd, args: []string{"-d"}, want: "--detail was removed in 0.6, get always prints the complete backup info"},
		{name: "ListCollection", newCmd: list.NewCmd, args: []string{"--collection", "coll1"}, want: "--collection was removed in 0.6, listing backups by collection is no longer supported"},
		{name: "ListCollectionShorthand", newCmd: list.NewCmd, args: []string{"-c", "coll1"}, want: "--collection was removed in 0.6, listing backups by collection is no longer supported"},
		{name: "RestoreCollections", newCmd: restore.NewCmd, args: []string{"--collections", "coll1"}, want: "--collections was removed in 0.6, use --filter instead"},
		{name: "RestoreCollectionsShorthand", newCmd: restore.NewCmd, args: []string{"-c", "coll1"}, want: "--collections was removed in 0.6, use --filter instead"},
		{name: "RestoreDatabases", newCmd: restore.NewCmd, args: []string{"--databases", "db1"}, want: "--databases was removed in 0.6, use --filter instead"},
		{name: "RestoreDatabaseCollections", newCmd: restore.NewCmd, args: []string{"--database_collections", `{"db1":[]}`}, want: "--database_collections was removed in 0.6, use --filter instead"},
		{name: "RestoreIndex", newCmd: restore.NewCmd, args: []string{"--restore_index"}, want: "--restore_index was removed in 0.6, use --rebuild_index instead"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := tt.newCmd(&root.Options{})
			cmd.SetArgs(tt.args)
			cmd.SetOut(io.Discard)
			cmd.SetErr(io.Discard)

			err := cmd.Execute()
			require.Error(t, err)
			assert.Equal(t, tt.want, err.Error())
		})
	}
}
