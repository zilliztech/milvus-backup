package root

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/cfg/loader"
	"github.com/zilliztech/milvus-backup/internal/jobstate"
	"github.com/zilliztech/milvus-backup/internal/log"
)

type Options struct {
	Config        string
	YamlOverrides []string
	ConsoleWriter io.Writer
}

// InitGlobalVars loads the configuration, whichever schema version the file is
// written in, and initializes logging from it. Everything downstream sees v2.
func (o *Options) InitGlobalVars() (*cfg.Config, error) {
	overrides, err := parseOverrides(o.YamlOverrides)
	if err != nil {
		return nil, err
	}

	params, err := loader.Load(o.Config, overrides)
	if err != nil {
		return nil, err
	}

	if path := params.ConfigFilePath(); path != "" {
		// This is a diagnostic, not output: keep it off stdout so a command
		// such as "get" or "config show" can write a clean document there.
		fmt.Fprintf(os.Stderr, "config: %s\n", path)
	}

	if err := log.InitLogger(logConfig(&params.Log, o.ConsoleWriter)); err != nil {
		return nil, fmt.Errorf("init logger: %w", err)
	}
	jobstate.Default().InitializePersistence(context.Background(), params.Restore.Persistence)

	return params, nil
}

// logConfig maps the log section onto the logger's own configuration, so the
// log package does not have to know about a configuration schema.
func logConfig(c *cfg.LogConfig, consoleWriter io.Writer) *log.Config {
	return &log.Config{
		Level:         c.Level.Val,
		Console:       c.Console.Val,
		ConsoleWriter: consoleWriter,
		File: log.FileLogConfig{
			Filename:   c.File.Path.Val,
			MaxSize:    c.File.MaxSizeMiB.Val,
			MaxDays:    c.File.MaxDays.Val,
			MaxBackups: c.File.MaxBackups.Val,
		},
	}
}

func NewCmd(opt *Options) *cobra.Command {
	cmd := &cobra.Command{
		CompletionOptions: cobra.CompletionOptions{
			DisableDefaultCmd: true,
		},
		Use:   "milvus-backup",
		Short: "milvus-backup is a backup & restore tool for Milvus",
		Long:  `milvus-backup is a backup & restore tool for Milvus.`,
		Run: func(cmd *cobra.Command, args []string) {
			cmd.Printf("execute %s args:%v error:%v\n", cmd.Name(), args, errors.New("unrecognized command"))
			os.Exit(1)
		},
	}

	cmd.PersistentFlags().StringVarP(&opt.Config, "config", "", "backup.yaml", "config YAML file of milvus")
	cmd.PersistentFlags().StringSliceVar(&opt.YamlOverrides, "set", []string{}, "Override yaml values using a capitalized snake case format (--set MILVUS_USER=Marco)")

	return cmd
}

func parseOverrides(envs []string) (map[string]string, error) {
	out := make(map[string]string, len(envs))
	for _, e := range envs {
		parts := strings.SplitN(e, "=", 2)
		if len(parts) != 2 {
			return nil, errors.New("invalid --set format, want KEY=VALUE")
		}
		out[parts[0]] = parts[1]
	}
	return out, nil
}
