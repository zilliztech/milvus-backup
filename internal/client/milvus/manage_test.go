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
	const secretBody = "secret-response-sentinel"
	for _, tc := range []struct {
		name        string
		user        string
		password    string
		override    bool
		firstStatus int
		retryStatus int
		body        string
		wantAuth    bool
		wantErr     bool
	}{
		{name: "Root", user: "root", password: "test-password", firstStatus: http.StatusUnauthorized, retryStatus: http.StatusOK, wantAuth: true},
		{name: "AdminAuthDisabled", user: "root", password: "test-password", firstStatus: http.StatusOK},
		{name: "NonRoot", user: "backup", password: "test-password", firstStatus: http.StatusUnauthorized, wantErr: true},
		{name: "NoCredentials", firstStatus: http.StatusUnauthorized, wantErr: true},
		{name: "RootEmptyPassword", user: "root", firstStatus: http.StatusUnauthorized, wantErr: true},
		{name: "RequestOverride", user: "root", password: "test-password", override: true, firstStatus: http.StatusUnauthorized, wantErr: true},
		{name: "WrongPassword", user: "root", password: "test-password", firstStatus: http.StatusUnauthorized, retryStatus: http.StatusUnauthorized, wantAuth: true, wantErr: true},
		{name: "ForbiddenDoesNotRetry", user: "root", password: "test-password", firstStatus: http.StatusForbidden, wantErr: true},
		{name: "ServerErrorDoesNotRetry", user: "root", password: "test-password", firstStatus: http.StatusInternalServerError, wantErr: true},
		{name: "InvalidMsg", user: "root", password: "test-password", firstStatus: http.StatusOK, body: `{"msg":"ERR","ezk":"` + secretBody + `"}`, wantErr: true},
		{name: "EmptyEZK", user: "root", password: "test-password", firstStatus: http.StatusOK, body: `{"msg":"OK","ezk":""}`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/management/rootcoord/ez/backup", r.URL.Path)
				assert.Equal(t, "db", r.URL.Query().Get("db_name"))
				if calls.Add(1) == 1 {
					assert.Empty(t, r.Header.Get("Authorization"))
					w.WriteHeader(tc.firstStatus)
					if tc.firstStatus != http.StatusOK {
						_, _ = w.Write([]byte(secretBody))
						return
					}
				} else {
					user, password, ok := r.BasicAuth()
					assert.True(t, ok)
					assert.Equal(t, "root", user)
					assert.Equal(t, tc.password, password)
					assert.Equal(t, "true", r.Header.Get("X-Milvus-Admin-Request"))
					w.WriteHeader(tc.retryStatus)
					if tc.retryStatus != http.StatusOK {
						_, _ = w.Write([]byte(secretBody))
						return
					}
				}
				body := tc.body
				if body == "" {
					body = `{"msg":"OK","ezk":"test-ezk"}`
				}
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()

			c := &cfg.MilvusConfig{}
			c.Management.Endpoint.Val = srv.URL
			c.User.Val, c.Password.Val = tc.user, tc.password
			var override string
			if tc.override {
				c.Management.Endpoint.Val = "http://configured:9091"
				override = srv.URL
			}
			key, err := NewManage(c, override).GetEZK(t.Context(), "db")
			if tc.wantErr {
				require.Error(t, err)
				assert.Empty(t, key)
				if tc.password != "" {
					assert.NotContains(t, err.Error(), tc.password)
				}
				assert.NotContains(t, err.Error(), secretBody)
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
	for _, tc := range []struct {
		name           string
		redirectOnAuth bool
	}{
		{name: "OnInitialUnauthenticatedRequest", redirectOnAuth: false},
		{name: "OnAuthenticatedRetry", redirectOnAuth: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var redirected atomic.Bool
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected.Store(true)
				w.WriteHeader(http.StatusUnauthorized)
			}))
			defer other.Close()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.redirectOnAuth && r.Header.Get("Authorization") == "" {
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
		})
	}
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

func TestManagementGCRedactsErrorBodies(t *testing.T) {
	const sentinel = "upstream-secret-body"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(sentinel))
	}))
	defer srv.Close()

	c := &cfg.MilvusConfig{}
	c.Management.Endpoint.Val = srv.URL
	c.User.Val, c.Password.Val = "root", "test-password"
	cli := NewManage(c, "")

	_, err := cli.PauseGC(t.Context(), WithPauseSeconds(10))
	require.ErrorContains(t, err, "HTTP 403")
	assert.NotContains(t, err.Error(), sentinel)

	err = cli.ResumeGC(t.Context(), WithTicket("gc-ticket"))
	require.ErrorContains(t, err, "HTTP 403")
	assert.NotContains(t, err.Error(), sentinel)
}
