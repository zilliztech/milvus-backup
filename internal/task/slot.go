package task

import (
	"errors"
	"fmt"
	"sync"
)

// ErrSlotUnset is returned when a SlotReader is read before its producer has
// written a value.
var ErrSlotUnset = errors.New("task: slot value not set")

// Slot holds a typed runtime value produced by an upstream leaf and read by
// downstream leaves (or external callers) after a Serial barrier settles.
// A zero-value Slot is valid and ready to use; NewSlot attaches a symbolic name
// for error diagnostics and plan inspection.
type Slot[T any] struct {
	name string
	mu   sync.RWMutex
	val  T
	set  bool
}

// NewSlot constructs an empty Slot with a symbolic name used in error messages
// and plan inspection.
func NewSlot[T any](name string) *Slot[T] {
	return &Slot[T]{name: name}
}

// Name returns the symbolic name attached to s, or "" if s is nil or unnamed.
func (s *Slot[T]) Name() string {
	if s == nil {
		return ""
	}
	return s.name
}

// Reader returns a read-only view of s.
func (s *Slot[T]) Reader() SlotReader[T] {
	return SlotReader[T]{slot: s}
}

// Writer returns a write-only view of s.
func (s *Slot[T]) Writer() SlotWriter[T] {
	return SlotWriter[T]{slot: s}
}

// SlotWriter is the write-only view of a Slot held by its upstream producer.
// A zero-value SlotWriter acts as a no-op discard sink and never panics.
type SlotWriter[T any] struct {
	slot *Slot[T]
}

// Name returns the symbolic name of the underlying Slot, or "" if unwired.
func (w SlotWriter[T]) Name() string {
	return w.slot.Name()
}

// Set stores v in the underlying Slot, overwriting any value written by an
// earlier retry attempt. Calling Set on a zero-value SlotWriter is a no-op.
func (w SlotWriter[T]) Set(v T) {
	if w.slot == nil {
		return
	}
	w.slot.mu.Lock()
	w.slot.val = v
	w.slot.set = true
	w.slot.mu.Unlock()
}

// SlotReader is the read-only view of a Slot held by downstream consumers or
// outer plan handles.
type SlotReader[T any] struct {
	slot *Slot[T]
}

// Name returns the symbolic name of the underlying Slot, or "" if unwired.
func (r SlotReader[T]) Name() string {
	return r.slot.Name()
}

// Get reads the value stored in the underlying Slot, or returns ErrSlotUnset if
// no value has been written yet.
func (r SlotReader[T]) Get() (T, error) {
	var zero T
	if r.slot == nil {
		return zero, ErrSlotUnset
	}

	r.slot.mu.RLock()
	val, ok := r.slot.val, r.slot.set
	r.slot.mu.RUnlock()
	if !ok {
		if r.slot.name != "" {
			return zero, fmt.Errorf("%w: %q", ErrSlotUnset, r.slot.name)
		}
		return zero, ErrSlotUnset
	}

	return val, nil
}
