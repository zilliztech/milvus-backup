package server

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func newTestServer(t *testing.T, opts ...Option) *Server {
	t.Helper()

	s, err := New(cfg.New(), opts...)
	require.NoError(t, err)
	silenceEngine(s)

	return s
}

// newLoadedTestServer is the fork-capable counterpart of newTestServer:
// the params are Load'ed the way the real server's are, so a request can fork
// them. A hand-built cfg.New() has no source behind it, and Fork refuses one.
func newLoadedTestServer(t *testing.T, opts ...Option) *Server {
	t.Helper()

	params, err := cfg.Load("", nil)
	require.NoError(t, err)

	s, err := New(params, opts...)
	require.NoError(t, err)
	silenceEngine(s)

	return s
}

// silenceEngine drops the engine's slog request logger to a discard sink:
// gin.TestMode muted gin's access log, and echo has no test mode, so tests
// quiet the engine by hand to keep output readable.
func silenceEngine(s *Server) {
	s.engine.Logger = slog.New(slog.DiscardHandler)
}
