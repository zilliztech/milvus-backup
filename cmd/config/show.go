package config

import (
	"github.com/spf13/cobra"

	"github.com/zilliztech/milvus-backup/cmd/root"
)

func newShowCmd(opt *root.Options) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "show",
		Short: "print all configuration parameters with their values and sources",
		Long: `Print all configuration parameters in a table format showing:
- Parameter name (config file key)
- Current value (secrets are masked)
- Source: where the value came from (override, env, config, default)
- Source key: the specific key used to set the value`,

		RunE: func(cmd *cobra.Command, args []string) error {
			params, err := opt.InitGlobalVars()
			if err != nil {
				return err
			}
			return params.WriteTable(cmd.OutOrStdout())
		},
	}

	return cmd
}
