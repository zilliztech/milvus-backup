package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/zilliztech/milvus-backup/app"
	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cli/ui"
	"github.com/zilliztech/milvus-backup/internal/task"
)

type options struct {
	backupName string
	clusterID  string
	explain    bool
}

func (o *options) validate() error {
	if o.clusterID == "" {
		return errors.New("cluster id is required")
	}
	if o.backupName == "" {
		return errors.New("backup name is required")
	}

	return nil
}

func (o *options) addFlags(cmd *cobra.Command) {
	cmd.Flags().StringVarP(&o.backupName, "name", "n", "", "need to migrate backup name")
	cmd.Flags().StringVarP(&o.clusterID, "cluster_id", "c", "", "target cluster id")
	cmd.Flags().BoolVar(&o.explain, "explain", false, "print the execution plan without running the migration")
}

func (o *options) run(cmd *cobra.Command, params *cfg.Config) error {
	ctx := context.Background()

	if o.explain {
		tree, err := app.PlanMigrate(ctx, params, app.MigrateRequest{
			BackupName: o.backupName,
			ClusterID:  o.clusterID,
		})
		if err != nil {
			return fmt.Errorf("cmd: plan migrate backup: %w", err)
		}
		return ui.WritePlan(cmd.OutOrStdout(), tree.Snapshot())
	}

	mgr := task.DefaultManager()
	taskID := uuid.NewString()
	cloudJobID, err := app.StartMigrate(ctx, params, mgr, app.MigrateRequest{
		TaskID:     taskID,
		BackupName: o.backupName,
		ClusterID:  o.clusterID,
	})
	if err != nil {
		return fmt.Errorf("cmd: start migrate backup: %w", err)
	}

	snap, err := ui.Wait(ctx, mgr, taskID)
	if err != nil {
		return fmt.Errorf("cmd: wait migrate backup: %w", err)
	}
	if snap.State != task.StateSucceeded {
		return fmt.Errorf("cmd: migrate backup: %w", snap.Error)
	}

	jobID, err := cloudJobID.Get()
	if err != nil {
		return fmt.Errorf("cmd: read migrate job id: %w", err)
	}

	writeMigrateCompletion(cmd.OutOrStdout(), o.backupName, o.clusterID, jobID)

	return nil
}

func writeMigrateCompletion(w io.Writer, backupName, clusterID, jobID string) {
	fmt.Fprintf(w, "Successfully triggered migration with backup name: %s target cluster: %s \n", backupName, clusterID)
	fmt.Fprintf(w, "migration job id: %s. \n", jobID)
	fmt.Fprint(w, "You can check the progress of the migration job in Zilliz Cloud console.\n")
}

func NewCmd(initCfg func() (*cfg.Config, error)) *cobra.Command {
	var o options

	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "migrate backup data to a Zilliz Cloud cluster",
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
