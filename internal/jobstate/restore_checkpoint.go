package jobstate

import "sync"

// progressWriter is shared by the trackers of one resumable restore.
type progressWriter struct {
	mu   sync.Mutex
	task *restoreTask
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

func (w *progressWriter) checkpoint() { w.update(nil) }

// Secondary workers write disjoint entries, but each snapshot reads all
// entries. Serialize those writes with capture and publication. Ordinary
// trackers already protect their mutations with the collection lock.
func (w *progressWriter) update(change func()) {
	if w != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.task.mu.RLock()
		defer w.task.mu.RUnlock()
	}
	if change != nil {
		change()
	}
	if w == nil {
		return
	}
	t := w.task
	if t.state == RestoreStateExecuting && t.plan != nil {
		// Like terminal persistence, failures are logged by the store and
		// never change the execution result. The next checkpoint retries.
		_ = t.saveLocked(markerRunning)
	}
}
