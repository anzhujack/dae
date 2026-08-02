/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/daeuniverse/dae/control"
	"github.com/sirupsen/logrus"
)

type runtimeAPISnapshotterStub struct {
	mu      sync.Mutex
	queries []control.ActiveFlowQuery
	page    control.ActiveFlowPage
}

func (s *runtimeAPISnapshotterStub) SnapshotActiveFlows(query control.ActiveFlowQuery) control.ActiveFlowPage {
	s.mu.Lock()
	s.queries = append(s.queries, query)
	s.mu.Unlock()
	return s.page
}

func (s *runtimeAPISnapshotterStub) lastQuery(t *testing.T) control.ActiveFlowQuery {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.queries) == 0 {
		t.Fatal("snapshotter received no query")
	}
	return s.queries[len(s.queries)-1]
}

func runtimeAPITestClient(socketPath string) *http.Client {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		},
	}
	return &http.Client{Transport: transport, Timeout: 2 * time.Second}
}

func closeRuntimeAPITestServer(t *testing.T, api *runtimeAPI) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := api.Close(ctx); err != nil {
		t.Fatalf("runtime API Close() error = %v", err)
	}
}

func TestRuntimeAPIServesBoundedSnapshotOverPrivateUnixSocket(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "runtime.sock")
	generatedAt := time.Unix(123, 0).UTC()
	stub := &runtimeAPISnapshotterStub{page: control.ActiveFlowPage{
		GeneratedAt: generatedAt,
		Counts:      control.ActiveFlowCounts{TCP: 2, UDP: 1, Total: 3},
		Matched:     1,
		Offset:      4,
		Limit:       500,
		Items: []control.ActiveFlow{{
			ID:          9007199254740993,
			Protocol:    "tcp",
			Source:      "192.0.2.10:41000",
			Destination: "198.51.100.20:443",
			Domain:      "example.com",
			Target:      "example.com:443",
			Outbound:    "proxy-home",
			Node:        "node-a",
			Mark:        0x2a,
			StartedAt:   time.Unix(100, 0).UTC(),
			AgeSeconds:  23,
		}},
	}}

	api, err := startRuntimeAPI(socketPath, stub)
	if err != nil {
		t.Fatalf("startRuntimeAPI() error = %v", err)
	}
	defer closeRuntimeAPITestServer(t, api)

	info, err := os.Stat(socketPath)
	if err != nil {
		t.Fatalf("stat runtime socket: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("runtime API path mode = %v, want socket", info.Mode())
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("runtime socket permissions = %#o, want 0600", got)
	}

	resp, err := runtimeAPITestClient(socketPath).Get("http://unix/v1/connections?limit=999&offset=4&protocol=TCP&q=Example")
	if err != nil {
		t.Fatalf("GET runtime API: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}

	var page control.ActiveFlowPage
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		t.Fatalf("decode runtime snapshot: %v", err)
	}
	if page.Counts != stub.page.Counts || page.Matched != 1 || len(page.Items) != 1 || page.Items[0].ID != 9007199254740993 {
		t.Fatalf("runtime page = %+v", page)
	}
	if got := stub.lastQuery(t); got != (control.ActiveFlowQuery{Protocol: "tcp", Query: "Example", Offset: 4, Limit: 500}) {
		t.Fatalf("snapshot query = %+v", got)
	}
}

func TestRuntimeAPIValidatesMethodPathAndQuery(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "runtime.sock")
	stub := &runtimeAPISnapshotterStub{page: control.ActiveFlowPage{Items: []control.ActiveFlow{}}}
	api, err := startRuntimeAPI(socketPath, stub)
	if err != nil {
		t.Fatalf("startRuntimeAPI() error = %v", err)
	}
	defer closeRuntimeAPITestServer(t, api)
	client := runtimeAPITestClient(socketPath)

	cases := []struct {
		name   string
		method string
		path   string
		status int
	}{
		{name: "method", method: http.MethodPost, path: "/v1/connections", status: http.StatusMethodNotAllowed},
		{name: "path", method: http.MethodGet, path: "/v1/unknown", status: http.StatusNotFound},
		{name: "protocol", method: http.MethodGet, path: "/v1/connections?protocol=icmp", status: http.StatusBadRequest},
		{name: "negative limit", method: http.MethodGet, path: "/v1/connections?limit=-1", status: http.StatusBadRequest},
		{name: "bad limit", method: http.MethodGet, path: "/v1/connections?limit=nope", status: http.StatusBadRequest},
		{name: "negative offset", method: http.MethodGet, path: "/v1/connections?offset=-1", status: http.StatusBadRequest},
		{name: "long query", method: http.MethodGet, path: "/v1/connections?q=" + strings.Repeat("界", 129), status: http.StatusBadRequest},
		{name: "unknown parameter", method: http.MethodGet, path: "/v1/connections?secret=1", status: http.StatusBadRequest},
		{name: "duplicate parameter", method: http.MethodGet, path: "/v1/connections?limit=1&limit=2", status: http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, "http://unix"+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("runtime API request: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("status = %d, want %d, body = %s", resp.StatusCode, tc.status, body)
			}
			if got := resp.Header.Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
		})
	}
}

func TestRuntimeAPISocketSafety(t *testing.T) {
	t.Run("ordinary file is never removed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "runtime.sock")
		const content = "do-not-remove"
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := startRuntimeAPI(path, &runtimeAPISnapshotterStub{}); err == nil {
			t.Fatal("startRuntimeAPI() error = nil, want ordinary-file refusal")
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != content {
			t.Fatalf("ordinary file after refusal = %q, %v", got, err)
		}
	})

	t.Run("active socket is never replaced", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "runtime.sock")
		listener, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		before, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := startRuntimeAPI(path, &runtimeAPISnapshotterStub{}); err == nil {
			t.Fatal("startRuntimeAPI() error = nil, want live-socket refusal")
		}
		after, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(before, after) {
			t.Fatal("active socket inode changed")
		}
	})

	t.Run("stale socket is replaced and left for next startup", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "runtime.sock")
		addr := &net.UnixAddr{Name: path, Net: "unix"}
		stale, err := net.ListenUnix("unix", addr)
		if err != nil {
			t.Fatal(err)
		}
		stale.SetUnlinkOnClose(false)
		if err := stale.Close(); err != nil {
			t.Fatal(err)
		}
		staleInfo, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}

		api, err := startRuntimeAPI(path, &runtimeAPISnapshotterStub{page: control.ActiveFlowPage{Items: []control.ActiveFlow{}}})
		if err != nil {
			t.Fatalf("startRuntimeAPI() error = %v", err)
		}
		activeInfo, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(staleInfo, activeInfo) {
			t.Fatal("stale socket inode was not replaced")
		}
		closeRuntimeAPITestServer(t, api)
		closedInfo, err := os.Lstat(path)
		if err != nil {
			t.Fatalf("published socket missing after close: %v", err)
		}
		if !os.SameFile(activeInfo, closedInfo) {
			t.Fatal("close replaced the published socket inode")
		}

		restarted, err := startRuntimeAPI(path, &runtimeAPISnapshotterStub{page: control.ActiveFlowPage{Items: []control.ActiveFlow{}}})
		if err != nil {
			t.Fatalf("restart over stale socket: %v", err)
		}
		defer closeRuntimeAPITestServer(t, restarted)
		restartedInfo, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(closedInfo, restartedInfo) {
			t.Fatal("restart did not replace the stale socket inode")
		}
	})
}

func TestRuntimeAPISocketPathFromEnvironment(t *testing.T) {
	const envName = "KDAE_RUNTIME_API_SOCKET"
	t.Setenv(envName, "")
	path, enabled, err := runtimeAPISocketPathFromValue("", false)
	if err != nil || !enabled || path != defaultRuntimeAPISocketPath {
		t.Fatalf("unset environment = path:%q enabled:%v err:%v", path, enabled, err)
	}
	path, enabled, err = runtimeAPISocketPathFromValue("off", true)
	if err != nil || enabled || path != "" {
		t.Fatalf("off environment = path:%q enabled:%v err:%v", path, enabled, err)
	}
	path, enabled, err = runtimeAPISocketPathFromValue(defaultRuntimeAPISocketPath, true)
	if err != nil || !enabled || path != defaultRuntimeAPISocketPath {
		t.Fatalf("fixed environment = path:%q enabled:%v err:%v", path, enabled, err)
	}
	if _, _, err := runtimeAPISocketPathFromValue("relative.sock", true); err == nil {
		t.Fatal("relative runtime socket path error = nil")
	}
}

func TestRuntimeAPIEnvironmentStartupIsOptionalAndNonFatal(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		t.Setenv(runtimeAPISocketEnv, "off")
		if api := startRuntimeAPIFromEnvironment(logrus.New(), &runtimeAPISnapshotterStub{}); api != nil {
			closeRuntimeAPITestServer(t, api)
			t.Fatal("disabled runtime API started a server")
		}
	})

	t.Run("invalid path degrades to warning", func(t *testing.T) {
		t.Setenv(runtimeAPISocketEnv, "relative.sock")
		var logs bytes.Buffer
		log := logrus.New()
		log.SetOutput(&logs)
		if api := startRuntimeAPIFromEnvironment(log, &runtimeAPISnapshotterStub{}); api != nil {
			closeRuntimeAPITestServer(t, api)
			t.Fatal("invalid runtime API path started a server")
		}
		if !strings.Contains(logs.String(), "runtime API") {
			t.Fatalf("startup warning = %q, want runtime API context", logs.String())
		}
	})
}
