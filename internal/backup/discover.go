package backup

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"go.uber.org/zap"

	"github.com/zilliztech/milvus-backup/internal/cfg"
	"github.com/zilliztech/milvus-backup/internal/client/milvus"
	"github.com/zilliztech/milvus-backup/internal/collref"
	"github.com/zilliztech/milvus-backup/internal/filter"
	"github.com/zilliztech/milvus-backup/internal/log"
	"github.com/zilliztech/milvus-backup/internal/meta"
)

// Discovery holds the read-only cluster metadata resolved before constructing a
// static backup task tree. It carries no open network connections.
type Discovery struct {
	MilvusVersion       string
	Format              string
	Strategy            Strategy
	DBNames             []string
	Collections         []collref.Name
	HasReplicateMessage bool
}

// Discover connects to Milvus with a short-lived gRPC client, resolves the
// cluster version, backup format, concrete strategy, databases, and collections
// (excluding external collections), and closes the connection before returning.
func Discover(ctx context.Context, params *cfg.Config, opt Option) (Discovery, error) {
	grpcCli, err := milvus.NewGrpc(&params.Milvus)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: create grpc client: %w", err)
	}
	defer func() {
		if closeErr := grpcCli.Close(); closeErr != nil {
			log.L().Warn("close discovery grpc client", zap.Error(closeErr))
		}
	}()

	return discoverWithGrpc(ctx, grpcCli, opt, log.L())
}

func discoverWithGrpc(ctx context.Context, grpcCli milvus.Grpc, opt Option, logger *zap.Logger) (Discovery, error) {
	version, err := grpcCli.GetVersion(ctx)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: get milvus version: %w", err)
	}

	format, err := resolveFormat(grpcCli, opt.Format)
	if err != nil {
		return Discovery{}, err
	}

	strategy, err := resolveStrategy(grpcCli, opt.Strategy, logger)
	if err != nil {
		return Discovery{}, err
	}

	dbNames, collections, err := listDBAndNames(ctx, grpcCli, opt.Filter, logger)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: list db and collection: %w", err)
	}

	collections, err = excludeExternalColl(ctx, grpcCli, collections, logger)
	if err != nil {
		return Discovery{}, fmt.Errorf("backup: exclude external collection: %w", err)
	}

	return Discovery{
		MilvusVersion:       version,
		Format:              format,
		Strategy:            strategy,
		DBNames:             dbNames,
		Collections:         collections,
		HasReplicateMessage: grpcCli.HasFeature(milvus.ReplicateMessage),
	}, nil
}

// resolveFormat maps the requested format to the artifact the backup is written
// in. Auto follows the version fork: a 3.0 or newer server gets the snapshot
// format, anything older falls back to binlogs. --format=snapshot needs a 3.0+
// server. --format=binlog is accepted on any server.
func resolveFormat(grpcCli milvus.Grpc, format Format) (string, error) {
	if format == FormatBinlog {
		return meta.FormatBinlog, nil
	}

	if !grpcCli.HasFeature(milvus.Snapshot) {
		if format == FormatAuto {
			return meta.FormatBinlog, nil
		}
		return "", fmt.Errorf("backup: the snapshot format needs a milvus 3.0 or newer server")
	}

	return meta.FormatSnapshot, nil
}

func resolveStrategy(grpcCli milvus.Grpc, strategy Strategy, logger *zap.Logger) (Strategy, error) {
	switch strategy {
	case StrategyAuto:
		if grpcCli.HasFeature(milvus.FlushAll) {
			logger.Info("use bulk flush plan")
			return StrategyBulkFlush, nil
		}
		logger.Info("use serial flush plan")
		return StrategySerialFlush, nil
	case StrategyMetaOnly, StrategySkipFlush, StrategyBulkFlush, StrategySerialFlush:
		return strategy, nil
	default:
		return StrategyAuto, fmt.Errorf("backup: unsupported strategy: %s", strategy)
	}
}

type milvusLister struct {
	grpc milvus.Grpc
}

func (l milvusLister) ListDatabases(ctx context.Context) ([]string, error) {
	if !l.grpc.HasFeature(milvus.MultiDatabase) {
		return []string{collref.DefaultDBName}, nil
	}
	return l.grpc.ListDatabases(ctx)
}

func (l milvusLister) ListCollections(ctx context.Context, db string) ([]string, error) {
	resp, err := l.grpc.ListCollections(ctx, db)
	if err != nil {
		return nil, err
	}
	return resp.CollectionNames, nil
}

func listDBAndNames(ctx context.Context, grpcCli milvus.Grpc, f filter.Spec, logger *zap.Logger) ([]string, []collref.Name, error) {
	dbNames, collRefs, err := f.Resolve(ctx, milvusLister{grpc: grpcCli})
	if err != nil {
		return nil, nil, fmt.Errorf("backup: resolve filter: %w", err)
	}

	logger.Info("listed collections",
		zap.Strings("db", dbNames),
		zap.Strings("colls", nameStrings(collRefs)))

	return dbNames, collRefs, nil
}

// excludeExternalColl drops external collections from collRefs. An external
// collection only maps data owned by an external source, so Milvus has no
// binlog to copy and a restore cannot rebuild it.
func excludeExternalColl(ctx context.Context, grpcCli milvus.Grpc, collRefs []collref.Name, logger *zap.Logger) ([]collref.Name, error) {
	remain := make([]collref.Name, 0, len(collRefs))
	var external []collref.Name

	for _, collRef := range collRefs {
		resp, err := grpcCli.DescribeCollection(ctx, collRef.DBName(), collRef.CollName())
		if err != nil {
			return nil, fmt.Errorf("backup: describe collection %s: %w", collRef, err)
		}

		if typeutil.IsExternalCollection(resp.GetSchema()) {
			external = append(external, collRef)
			continue
		}
		remain = append(remain, collRef)
	}

	if len(external) != 0 {
		logger.Info("skip external collections, their data is not stored in milvus",
			zap.Strings("colls", nameStrings(external)))
	}

	return remain, nil
}

func nameStrings(collRefs []collref.Name) []string {
	out := make([]string, 0, len(collRefs))
	for _, collRef := range collRefs {
		out = append(out, collRef.String())
	}
	return out
}
