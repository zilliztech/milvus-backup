package ui

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestSessionConsoleLifecycle(t *testing.T) {
	t.Run("FlushesInterceptedLogsWhenZeroBarsAdded", func(t *testing.T) {
		defer goleak.VerifyNone(t)

		var out bytes.Buffer
		cw := newConsoleWriter(&out)

		sess := newSession(cw, &out)
		n, err := cw.Write([]byte("ERROR: preflight failed before any bar started\n"))
		require.NoError(t, err)
		assert.Positive(t, n)

		sess.Close()
		assert.Equal(t, "ERROR: preflight failed before any bar started\n", out.String())
	})

	t.Run("DetachesCleanlyAndAllowsSequentialSessions", func(t *testing.T) {
		defer goleak.VerifyNone(t)

		var out bytes.Buffer
		cw := newConsoleWriter(&out)

		_, err := cw.Write([]byte("before\n"))
		require.NoError(t, err)

		s1 := newSession(cw, &out)
		b1 := s1.Progress().AddBar(10)
		_, err = cw.Write([]byte("during-1\n"))
		require.NoError(t, err)
		b1.SetTotal(-1, true)
		s1.Close()

		// Must not hit mpb.ErrDone[*mpb.Progress] after Close.
		_, err = cw.Write([]byte("between\n"))
		require.NoError(t, err)

		s2 := newSession(cw, &out)
		_, err = cw.Write([]byte("during-2\n"))
		require.NoError(t, err)
		s2.Close()
		// Close is idempotent.
		s2.Close()

		_, err = cw.Write([]byte("after\n"))
		require.NoError(t, err)

		got := out.String()
		assert.Contains(t, got, "before\n")
		assert.Contains(t, got, "during-1\n")
		assert.Contains(t, got, "between\n")
		assert.Contains(t, got, "during-2\n")
		assert.Contains(t, got, "after\n")
	})

	t.Run("CloseNeverHangsWithUnfinishedBars", func(t *testing.T) {
		defer goleak.VerifyNone(t)

		var out bytes.Buffer
		sess := NewSessionWithOutput(&out)
		bar := sess.Progress().AddBar(0)
		bar.SetTotal(100, false)
		bar.SetCurrent(42)

		// Leaving the bar unfinished (as on an unexpected panic or partial
		// unit test) must still tear down cleanly without blocking forever.
		sess.Close()
		assert.True(t, bar.Aborted())
	})
}
