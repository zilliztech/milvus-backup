package storage

import (
	"context"
	"fmt"
	"iter"
	"strings"

	"github.com/samber/lo/mutable"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/zilliztech/milvus-backup/internal/log"
)

type CopyPrefixOpt struct {
	Src  Client
	Dest Client

	SrcPrefix  string
	DestPrefix string

	Sem *semaphore.Weighted

	Streaming bool
}

type CopyPrefixTask struct {
	opt CopyPrefixOpt

	copier copier

	logger *zap.Logger
}

func NewCopyPrefixTask(opt CopyPrefixOpt) *CopyPrefixTask {
	return &CopyPrefixTask{
		opt: opt,

		copier: newCopier(opt.Src, opt.Dest, opt.Sem, opt.Streaming),

		logger: log.L().With(zap.String("src", opt.SrcPrefix), zap.String("dest", opt.DestPrefix)),
	}
}

// Copied returns the number of effective bytes copied so far in the current or
// most recent Execute run.
func (c *CopyPrefixTask) Copied() int64 {
	return c.copier.copied()
}

func (c *CopyPrefixTask) attrs(ctx context.Context) iter.Seq2[CopyAttr, error] {
	return func(yield func(CopyAttr, error) bool) {
		for src, err := range c.opt.Src.NewObjectIter(ctx, c.opt.SrcPrefix, true) {
			if err != nil {
				yield(CopyAttr{}, fmt.Errorf("storage: copy prefix iter object: %w", err))
				return
			}
			if src.IsEmpty() && strings.HasSuffix(src.Key, "/") {
				continue
			}

			destKey := strings.Replace(src.Key, c.opt.SrcPrefix, c.opt.DestPrefix, 1)
			if !yield(CopyAttr{Src: src, DestKey: destKey}, nil) {
				return
			}
		}
	}
}

func (c *CopyPrefixTask) Execute(ctx context.Context) error {
	c.logger.Info("start copy prefix")
	c.copier.reset()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := c.copier.copy(ctx, c.attrs(ctx)); err != nil {
		return fmt.Errorf("storage: copy prefix: %w", err)
	}

	return nil
}

type CopyObjectsOpt struct {
	Src  Client
	Dest Client

	Attrs []CopyAttr

	Sem *semaphore.Weighted

	Streaming bool
}

type CopyObjectsTask struct {
	opt CopyObjectsOpt

	copier copier
}

func NewCopyObjectsTask(opt CopyObjectsOpt) *CopyObjectsTask {
	return &CopyObjectsTask{
		opt: opt,

		copier: newCopier(opt.Src, opt.Dest, opt.Sem, opt.Streaming),
	}
}

// Copied returns the number of effective bytes copied so far in the current or
// most recent Execute run.
func (c *CopyObjectsTask) Copied() int64 {
	return c.copier.copied()
}

func (c *CopyObjectsTask) Execute(ctx context.Context) error {
	c.copier.reset()

	// shuffle to avoid hot region
	mutable.Shuffle(c.opt.Attrs)

	if err := c.copier.copy(ctx, sliceCopyAttrs(c.opt.Attrs)); err != nil {
		return fmt.Errorf("storage: copy objects: %w", err)
	}

	return nil
}
