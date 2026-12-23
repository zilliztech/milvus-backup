package jobstate

import (
	"sync"
	"sync/atomic"
)

// progressWriter is shared by the trackers of one resumable restore.
type progressWriter struct {
	mu           sync.Mutex
	secondaryMu  sync.RWMutex
	task         *restoreTask
	version      atomic.Uint64
	savedVersion uint64 // guarded by mu
}

// Called under Store.mu when registering or loading a task.
func (s *Store) attachPersistenceLocked(t *restoreTask) {
	t.persistence = s
	c := &s.persistence.config
	if !t.enableResume || !c.Enabled.Val || !c.SaveOnProgress.Val {
		return
	}
	t.writer = &progressWriter{task: t}
	for _, coll := range t.collTask {
		coll.writer = t.writer
	}
	t.writer.attachSecondary()
}

// Trackers publish their changes before requesting a checkpoint. A writer
// ahead of us in the queue may already have saved our update.
func (w *progressWriter) checkpoint() {
	if w == nil {
		return
	}
	request := w.version.Add(1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if request <= w.savedVersion {
		return
	}

	t := w.task
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.state != RestoreStateExecuting || t.plan == nil {
		return
	}
	// Capture the watermark before encoding. Requests arriving during I/O
	// still need a save, and a failed write must not suppress queued retries.
	version := w.version.Load()
	if err := t.saveLocked(markerRunning); err == nil {
		w.savedVersion = version
	}
}

// Publish secondary progress before joining the checkpoint queue. Never
// hold secondaryMu while waiting for a writer that needs it for capture.
func (w *progressWriter) update(change func()) {
	if w == nil {
		change()
		return
	}
	w.secondaryMu.Lock()
	change()
	w.secondaryMu.Unlock()
	w.checkpoint()
}
