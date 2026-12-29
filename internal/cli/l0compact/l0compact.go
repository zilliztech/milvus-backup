package l0compact

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/internal/backup"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cli/ui"
	"github.com/zilliztech/milvus-backup/internal/task"
)

type options struct {
	name    string
	output  string
	force   bool
	explain bool
}

func (o *options) validate() error {
	if o.name == "" {
		return errors.New("backup name is required (--name)")
	}
	// Validate like `create` does: rejects blanks, special characters, and names
	// not starting with a letter/underscore — so `/`, `.`, `..` can't escape the
	// backup root via path.Join.
	if err := backup.ValidateName(o.name); err != nil {
		return fmt.Errorf("invalid --name %q: %w", o.name, err)
	}
	if o.output == "" {
		o.output = o.name + "_l0compacted"
	}
	if o.output == o.name {
		return errors.New("output must differ from source backup name")
	}
	if err := backup.ValidateName(o.output); err != nil {
		return fmt.Errorf("invalid --output %q: %w", o.output, err)
	}
	return nil
}

func (o *options) run(cmd *cobra.Command, params *cfg.Config) error {
	ctx := context.Background()

	if o.explain {
		tree, err := app.PlanL0Compact(ctx, params, app.L0CompactRequest{
			BackupName: o.name,
			OutputName: o.output,
			Force:      o.force,
		})
		if err != nil {
			return fmt.Errorf("cmd: plan l0compact: %w", err)
		}
		return ui.WritePlan(cmd.OutOrStdout(), tree.Snapshot())
	}

	mgr := task.DefaultManager()
	taskID := uuid.NewString()
	if err := app.StartL0Compact(ctx, params, mgr, app.L0CompactRequest{
		TaskID:     taskID,
		BackupName: o.name,
		OutputName: o.output,
		Force:      o.force,
	}); err != nil {
		return fmt.Errorf("cmd: start l0compact: %w", err)
	}

	snap, err := ui.Wait(ctx, mgr, taskID)
	if err != nil {
		return fmt.Errorf("cmd: wait l0compact: %w", err)
	}
	if snap.State != task.StateSucceeded {
		return fmt.Errorf("cmd: l0compact: %w", snap.Error)
	}

	cmd.Printf("l0compact done: %s -> %s\n", o.name, o.output)
	return nil
}

func NewCmd(initCfg func() (*cfg.Config, error)) *cobra.Command {
	var o options
	cmd := &cobra.Command{
		Use:   "l0compact",
		Short: "fold a backup's L0 (delete-only) segments into per-segment deltalogs so it restores without L0 import",
		Long: "Fold a backup's L0 (delete-only) segments into per-segment deltalogs so it restores without L0 import.\n\n" +
			"The output is a complete, standalone backup: every insert_log and delta_log object from the source is\n" +
			"physically copied into the output backup (the source is left untouched). This roughly doubles the\n" +
			"object-storage space used by the source backup, so ensure the bucket has room before running.",
		RunE: func(cmd *cobra.Command, args []string) error {
			params, err := initCfg()
			if err != nil {
				return err
			}
			if err := o.validate(); err != nil {
				return err
			}
			return o.run(cmd, params)
		},
	}
	cmd.Flags().StringVarP(&o.name, "name", "n", "", "name of the backup to l0compact")
	cmd.Flags().StringVarP(&o.output, "output", "o", "", "output backup name (default: <name>_l0compacted)")
	cmd.Flags().BoolVar(&o.force, "force", false, "overwrite the destination backup if it already exists")
	cmd.Flags().BoolVar(&o.explain, "explain", false, "print the execution plan without compacting the backup")
	return cmd
}
