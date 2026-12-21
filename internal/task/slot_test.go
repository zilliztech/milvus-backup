package task

import (
	"context"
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
}

func TestSlotHandoffAcrossTreeBarriers(t *testing.T) {
	t.Run("SerialBarrierBroadcastsToParallelConsumers", func(t *testing.T) {
		type lease struct {
			endpoint string
			prefix   string
		}

		staging := NewSlot[lease]("staging-volume")
		outA := NewSlot[string]("consumer-a")
		outB := NewSlot[string]("consumer-b")

		readA := staging.Reader()
		readB := staging.Reader()
		writeStaging := staging.Writer()
		writeA := outA.Writer()
		writeB := outB.Writer()

		tree, err := NewTree(Serial("job",
			LeafFunc("apply", func(context.Context) error {
				writeStaging.Set(lease{endpoint: "s3.example.com", prefix: "upload/1/"})
				return nil
			}),
			Parallel("workers",
				LeafFunc("worker-a", func(context.Context) error {
					v, err := readA.Get()
					if err != nil {
						return err
					}
					writeA.Set(v.endpoint + ":" + v.prefix + "a")
					return nil
				}),
				LeafFunc("worker-b", func(context.Context) error {
					v, err := readB.Get()
					if err != nil {
						return err
					}
					writeB.Set(v.endpoint + ":" + v.prefix + "b")
					return nil
				}),
			),
		))
		require.NoError(t, err)
		require.NoError(t, tree.Run(context.Background()))

		gotA, err := outA.Reader().Get()
		require.NoError(t, err)
		assert.Equal(t, "s3.example.com:upload/1/a", gotA)

		gotB, err := outB.Reader().Get()
		require.NoError(t, err)
		assert.Equal(t, "s3.example.com:upload/1/b", gotB)
	})

	t.Run("UnsetSlotSurfacesRootCauseFailure", func(t *testing.T) {
		unwired := NewSlot[string]("missing-upstream")
		reader := unwired.Reader()

		tree, err := NewTree(LeafFunc("consumer", func(context.Context) error {
			_, err := reader.Get()
			return err
		}))
		require.NoError(t, err)

		runErr := tree.Run(context.Background())
		require.ErrorIs(t, runErr, ErrSlotUnset)
		assert.ErrorContains(t, runErr, `"missing-upstream"`)
		assert.Equal(t, StateFailed, tree.Snapshot().State)
	})
}
