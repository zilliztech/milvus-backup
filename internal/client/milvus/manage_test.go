package milvus

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zilliztech/milvus-backup/internal/cfg"
)

func TestManagementAdminAuth(t *testing.T) {
	for _, tc := range []struct {
		name     string
		user     string
		override bool
		open     bool
		reject   bool
		wantAuth bool
		wantErr  bool
	}{
		{name: "Root", user: "root", wantAuth: true},
		{name: "AdminAuthDisabled", user: "root", open: true},
		{name: "NonRoot", user: "backup", wantErr: true},
		{name: "NoCredentials", wantErr: true},
		{name: "RequestOverride", user: "root", override: true, wantErr: true},
		{name: "WrongPassword", user: "root", reject: true, wantAuth: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/management/rootcoord/ez/backup", r.URL.Path)
				assert.Equal(t, "db", r.URL.Query().Get("db_name"))
				if calls.Add(1) == 1 {
					assert.Empty(t, r.Header.Get("Authorization"))
					if !tc.open {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
				} else {
					user, password, ok := r.BasicAuth()
					assert.True(t, ok)
					assert.Equal(t, "root", user)
					assert.Equal(t, "test-password", password)
					assert.Equal(t, "true", r.Header.Get("X-Milvus-Admin-Request"))
					if tc.reject {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"msg":"OK","ezk":"test-ezk"}`))
			}))
			defer srv.Close()

			c := &cfg.MilvusConfig{}
			c.Management.Endpoint.Val = srv.URL
			c.User.Val, c.Password.Val = tc.user, "test-password"
			var override string
			if tc.override {
				c.Management.Endpoint.Val = "http://configured:9091"
				override = srv.URL
			}
			key, err := NewManage(c, override).GetEZK(t.Context(), "db")
			if tc.wantErr {
				require.Error(t, err)
				assert.Empty(t, key)
				assert.NotContains(t, err.Error(), c.Password.Val)
			} else {
				require.NoError(t, err)
				assert.Equal(t, "test-ezk", key)
			}
			if tc.wantAuth {
				assert.EqualValues(t, 2, calls.Load())
			} else {
				assert.EqualValues(t, 1, calls.Load())
			}
		})
	}
}

func TestManagementCredentialsNeverFollowRedirect(t *testing.T) {
	var redirected atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Store(true)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c := &cfg.MilvusConfig{}
	c.Management.Endpoint.Val = srv.URL
	c.User.Val, c.Password.Val = "root", "test-password"
	_, err := NewManage(c, "").GetEZK(t.Context(), "db")
	assert.Error(t, err)
	assert.False(t, redirected.Load())
}

func TestManagementGCUsesAdminAuth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		assert.Equal(t, "root", user)
		assert.Equal(t, "test-password", password)
		assert.Equal(t, "true", r.Header.Get("X-Milvus-Admin-Request"))
		switch r.URL.Path {
		case "/management/datacoord/garbage_collection/pause":
			assert.Equal(t, "10", r.URL.Query().Get("pause_seconds"))
			_, _ = w.Write([]byte(`{"ticket":"gc-ticket"}`))
		case "/management/datacoord/garbage_collection/resume":
			assert.Equal(t, "gc-ticket", r.URL.Query().Get("ticket"))
			_, _ = w.Write([]byte(`{"msg":"OK"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := &cfg.MilvusConfig{}
	c.Management.Endpoint.Val = srv.URL
	c.User.Val, c.Password.Val = "root", "test-password"
	cli := NewManage(c, "")
	ticket, err := cli.PauseGC(t.Context(), WithPauseSeconds(10))
	require.NoError(t, err)
	require.Equal(t, "gc-ticket", ticket)
	require.NoError(t, cli.ResumeGC(t.Context(), WithTicket(ticket)))
}
