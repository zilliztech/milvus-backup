package storagetest

import (
	"iter"

	"github.com/zilliztech/milvus-backup/internal/storage"
)

// NewMockObjectIterator returns a sequence that yields objs without error,
// for tests that stub storage.Client.NewObjectIter.
func NewMockObjectIterator(objs []storage.ObjectAttr) iter.Seq2[storage.ObjectAttr, error] {
	return func(yield func(storage.ObjectAttr, error) bool) {
		for _, obj := range objs {
			if !yield(obj, nil) {
				return
			}
		}
	}
}
