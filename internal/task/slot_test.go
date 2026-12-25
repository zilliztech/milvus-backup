package task

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSlotReadWriteAndZeroValues(t *testing.T) {
	t.Run("ReadsAfterSetAndOverwritesOnRetry", func(t *testing.T) {
		s := NewSlot[int]("batch-count")
		assert.Equal(t, "batch-count", s.Name())

		r := s.Reader()
		w := s.Writer()
		assert.Equal(t, "batch-count", r.Name())
		assert.Equal(t, "batch-count", w.Name())

		_, err := r.Get()
		require.ErrorIs(t, err, ErrSlotUnset)
		assert.ErrorContains(t, err, `"batch-count"`)

		// Writing T's zero value marks the slot as set rather than leaving it unset.
		w.Set(0)
		got, err := r.Get()
		require.NoError(t, err)
		assert.Equal(t, 0, got)

		// A retried producer overwrites the previous attempt's value cleanly.
		w.Set(42)
		got, err = r.Get()
		require.NoError(t, err)
		assert.Equal(t, 42, got)
	})

	t.Run("ZeroAndNilHandlesNeverPanic", func(t *testing.T) {
		var zeroSlot Slot[string]
		_, err := zeroSlot.Reader().Get()
		require.ErrorIs(t, err, ErrSlotUnset)
		assert.Equal(t, ErrSlotUnset.Error(), err.Error())

		zeroSlot.Writer().Set("value")
		got, err := zeroSlot.Reader().Get()
		require.NoError(t, err)
		assert.Equal(t, "value", got)

		var nilSlot *Slot[string]
		assert.Empty(t, nilSlot.Name())
		nilSlot.Writer().Set("discarded")
		_, err = nilSlot.Reader().Get()
		require.ErrorIs(t, err, ErrSlotUnset)

		var zeroWriter SlotWriter[int]
		var zeroReader SlotReader[int]
		assert.Empty(t, zeroWriter.Name())
		assert.Empty(t, zeroReader.Name())
		zeroWriter.Set(7)
		_, err = zeroReader.Get()
		require.ErrorIs(t, err, ErrSlotUnset)
	})

	t.Run("ConcurrentReadsAndWritesAreRaceFree", func(t *testing.T) {
		s := NewSlot[int]("concurrent")
		r, w := s.Reader(), s.Writer()

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				w.Set(i)
				_, _ = r.Get()
			})
		}
		wg.Wait()

		got, err := r.Get()
		require.NoError(t, err)
		assert.GreaterOrEqual(t, got, 0)
		assert.Less(t, got, 8)
	})
}
