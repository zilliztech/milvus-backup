package del

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cli/ui"
	"github.com/zilliztech/milvus-backup/internal/task"
)

type options struct {
	name    string
	explain bool
}

func (o *options) validate() error {
	if o.name == "" {
		return errors.New("backup name is required")
	}

	return nil
}

func (o *options) addFlags(cmd *cobra.Command) {
	cmd.Flags().StringVarP(&o.name, "name", "n", "", "delete backup with this name")
	cmd.Flags().BoolVar(&o.explain, "explain", false, "print the execution plan without deleting the backup")
}

func (o *options) run(cmd *cobra.Command, params *cfg.Config) error {
	ctx := context.Background()

	if o.explain {
		tree, err := app.PlanDelete(ctx, params, app.DeleteBackupRequest{
			BackupName: o.name,
		})
		if err != nil {
			return fmt.Errorf("cmd: plan delete backup: %w", err)
		}
		return ui.WritePlan(cmd.OutOrStdout(), tree.Snapshot())
	}

	mgr := task.DefaultManager()
	taskID := uuid.NewString()
	if err := app.StartDelete(ctx, params, mgr, app.DeleteBackupRequest{
		TaskID:     taskID,
		BackupName: o.name,
	}); err != nil {
		return fmt.Errorf("cmd: start delete backup: %w", err)
	}

	snap, err := ui.Wait(ctx, mgr, taskID)
	if err != nil {
		return fmt.Errorf("cmd: wait delete backup: %w", err)
	}
	if snap.State != task.StateSucceeded {
		return fmt.Errorf("cmd: delete backup: %w", snap.Error)
	}

	cmd.Println(deleteSummaryLine(o.name, snap))

	return nil
}

func deleteSummaryLine(name string, snap task.NodeSnapshot) string {
	var done int64
	if snap.Meter != nil {
		done = snap.Meter.Done
	}
	cost := snap.EndTime.Sub(snap.StartTime)
	if cost >= time.Second {
		cost = cost.Truncate(time.Second)
	} else {
		cost = cost.Round(time.Millisecond)
	}
	return fmt.Sprintf("delete backup %q done: %s objects in %s", name, ui.FormatCount(done), cost)
}

func NewCmd(initCfg func() (*cfg.Config, error)) *cobra.Command {
	var o options

	cmd := &cobra.Command{
		Use:   "delete",
		Short: "delete a backup by name",

		RunE: func(cmd *cobra.Command, args []string) error {
			params, err := initCfg()
			if err != nil {
				return err
			}

			if err := o.validate(); err != nil {
				return err
			}

			err = o.run(cmd, params)
			cobra.CheckErr(err)

			return nil
		},
	}

	o.addFlags(cmd)

	return cmd
}
