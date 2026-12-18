package cmd

import (
	"fmt"
	"os"

	"github.com/zilliztech/milvus-backup/cmd/check"
	"github.com/zilliztech/milvus-backup/cmd/config"
	"github.com/zilliztech/milvus-backup/cmd/create"
	"github.com/zilliztech/milvus-backup/cmd/get"
	"github.com/zilliztech/milvus-backup/cmd/l0compact"
	"github.com/zilliztech/milvus-backup/cmd/list"
	"github.com/zilliztech/milvus-backup/cmd/migrate"
	"github.com/zilliztech/milvus-backup/cmd/restore"
	"github.com/zilliztech/milvus-backup/cmd/root"
	"github.com/zilliztech/milvus-backup/cmd/server"
	"github.com/zilliztech/milvus-backup/internal/cli/del"
	"github.com/zilliztech/milvus-backup/internal/cli/ui"
)

func Execute() {
	opt := root.Options{
		ConsoleWriter: ui.Console,
	}

	cmd := root.NewCmd(&opt)

	cmd.AddCommand(check.NewCmd(&opt))
	cmd.AddCommand(config.NewCmd(&opt))
	cmd.AddCommand(create.NewCmd(&opt))
	cmd.AddCommand(del.NewCmd(opt.InitGlobalVars))
	cmd.AddCommand(get.NewCmd(&opt))
	cmd.AddCommand(l0compact.NewCmd(&opt))
	cmd.AddCommand(list.NewCmd(&opt))
	cmd.AddCommand(restore.NewCmd(&opt))
	cmd.AddCommand(server.NewCmd(&opt))
	cmd.AddCommand(migrate.NewCmd(&opt))

	cmd.SetOut(os.Stdout)
	cmd.SetErr(os.Stderr)

	// This is a diagnostic, not output: keep it off stdout so a command such as
	// "config migrate" can write a clean document there.
	cmd.PrintErrln(fmt.Sprintf("config: %s", opt.Config))

	if err := cmd.Execute(); err != nil {
		cmd.PrintErrln(err)
		os.Exit(1)
	}
}
