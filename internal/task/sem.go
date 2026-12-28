package task

import (
	"context"

	"golang.org/x/sync/semaphore"
)

// Sem is a named, ranked concurrency limit attached to ParallelNode or LeafNode
// via WithSem. NewTree statically verifies that nested semaphores along every
// root-to-leaf path never re-enter the same Sem and strictly ascend in rank,
// catching circular waits before Run begins.
type Sem struct {
	name  string
	limit int64
	rank  int
	w     *semaphore.Weighted
}

// NewSem constructs a tree-level semaphore with a diagnostic name, positive
// concurrency limit, and hierarchy rank. Invalid inputs (empty name or
// limit <= 0) are rejected by NewTree rather than panicking at construction.
func NewSem(name string, limit int64, rank int) *Sem {
	var w *semaphore.Weighted
	if limit > 0 {
		w = semaphore.NewWeighted(limit)
	}
	return &Sem{
		name:  name,
		limit: limit,
		rank:  rank,
		w:     w,
	}
}

func (s *Sem) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.w.Acquire(ctx, 1)
}

func (s *Sem) release() {
	s.w.Release(1)
}
