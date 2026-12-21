package ui

import (
	"io"
	"os"
	"sync"
	"time"

	"github.com/vbauerster/mpb/v8"
	"golang.org/x/term"
)

// DefaultBarWidth caps the `[===>---]` bar graphic width so wide terminals get
// a compact bar rather than stretching across the entire screen, while narrow
// terminals still shrink gracefully to the space left by decorators.
const DefaultBarWidth = 28

// Console routes CLI console logs so they do not clobber live progress bars.
// Outside an active Session it writes directly to os.Stderr (keeping os.Stdout
// clean for command output); while a Session is active it forwards writes
// through (*mpb.Progress).Write so log lines scroll above the bars.
//
// ref: https://github.com/vbauerster/mpb/issues/105
var Console = newConsoleWriter(os.Stderr)

type consoleWriter struct {
	mu       sync.RWMutex
	fallback io.Writer
	progress *mpb.Progress
}

func newConsoleWriter(fallback io.Writer) *consoleWriter {
	return &consoleWriter{fallback: fallback}
}

func (w *consoleWriter) setProgress(progress *mpb.Progress) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.progress = progress
}

func (w *consoleWriter) Write(p []byte) (int, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.progress == nil {
		return w.fallback.Write(p)
	}

	return w.progress.Write(p)
}

// IsTerminal reports whether the CLI progress stream (os.Stderr) is attached to
// an interactive terminal.
func IsTerminal() bool {
	return term.IsTerminal(int(os.Stderr.Fd()))
}

// Session owns a single-use mpb.Progress container driven by explicit Refresh
// ticks from the caller's poll loop rather than mpb's internal 150ms ticker,
// avoiding dual-ticker tearing between snapshot updates and bar mutations.
type Session struct {
	p          *mpb.Progress
	refreshCh  chan any
	shutdownCh chan any
	detach     func()
	closeOnce  sync.Once
}

// NewSession starts a progress session rendering to os.Stderr and hooks Console
// so concurrent log lines print above active bars until Close returns.
func NewSession(opts ...mpb.ContainerOption) *Session {
	return newSession(Console, os.Stderr, opts...)
}

// NewSessionWithOutput starts an isolated progress session writing to out
// without touching the global Console writer. Intended for unit tests.
func NewSessionWithOutput(out io.Writer, opts ...mpb.ContainerOption) *Session {
	return newSession(nil, out, opts...)
}

func newSession(cw *consoleWriter, out io.Writer, opts ...mpb.ContainerOption) *Session {
	refreshCh := make(chan any)
	shutdownCh := make(chan any)

	allOpts := make([]mpb.ContainerOption, 0, 3+len(opts))
	allOpts = append(allOpts,
		mpb.WithOutput(out),
		mpb.WithManualRefresh(refreshCh),
		mpb.WithShutdownNotifier(shutdownCh),
	)
	allOpts = append(allOpts, opts...)

	p := mpb.New(allOpts...)
	var detach func()
	if cw != nil {
		cw.setProgress(p)
		detach = func() { cw.setProgress(nil) }
	}

	return &Session{
		p:          p,
		refreshCh:  refreshCh,
		shutdownCh: shutdownCh,
		detach:     detach,
	}
}

// Progress returns the underlying mpb container for adding bars.
func (s *Session) Progress() *mpb.Progress {
	return s.p
}

// Refresh triggers one render cycle if the container has not yet shut down.
func (s *Session) Refresh() {
	select {
	case s.refreshCh <- time.Now():
	case <-s.shutdownCh:
	}
}

// Close detaches Console, flushes any buffered (*mpb.Progress).Write bytes and
// settled bar removal frames, and shuts down all bar and container goroutines.
// Shutdown (rather than Wait) is used after the two synchronous refresh passes
// so an early return or panic that left a bar unfinished can never deadlock
// defer sess.Close().
func (s *Session) Close() {
	s.closeOnce.Do(func() {
		if s.detach != nil {
			s.detach()
		}
		// Pass 1 flushes intercepted p.Write bytes and advances any settled or
		// aborted BarRemoveOnComplete bars to shutdown==1; Pass 2 erases those
		// removed bars from the terminal before p.Shutdown cancels any orphans
		// and waits for bwg and pwg.
		s.Refresh()
		s.Refresh()
		s.p.Shutdown()
	})
}
