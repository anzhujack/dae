/*
 * SPDX-License-Identifier: AGPL-3.0-only
 * Copyright (c) 2026, daeuniverse Organization <dae@v2raya.org>
 */

package cmd

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/daeuniverse/dae/control"
	"github.com/sirupsen/logrus"
)

const (
	defaultRuntimeAPISocketPath = "/var/run/kdae-runtime.sock"
	runtimeAPISocketEnv         = "KDAE_RUNTIME_API_SOCKET"
	runtimeAPIDefaultLimit      = 200
	runtimeAPIMaxLimit          = 500
	runtimeAPIMaxQueryRunes     = 128
	runtimeAPIShutdownTimeout   = 2 * time.Second
)

type activeFlowSnapshotter interface {
	SnapshotActiveFlows(control.ActiveFlowQuery) control.ActiveFlowPage
}

type runtimeAPI struct {
	listener  *net.UnixListener
	server    *http.Server
	serveDone chan error

	closeOnce sync.Once
	closeErr  error
}

func runtimeAPISocketPathFromValue(value string, present bool) (path string, enabled bool, err error) {
	value = strings.TrimSpace(value)
	if !present || value == "" {
		return defaultRuntimeAPISocketPath, true, nil
	}
	if strings.EqualFold(value, "off") {
		return "", false, nil
	}
	if filepath.Clean(value) == defaultRuntimeAPISocketPath {
		return defaultRuntimeAPISocketPath, true, nil
	}
	return "", false, fmt.Errorf("%s may only be off or %s", runtimeAPISocketEnv, defaultRuntimeAPISocketPath)
}

func runtimeAPISocketPathFromEnvironment() (path string, enabled bool, err error) {
	value, present := os.LookupEnv(runtimeAPISocketEnv)
	return runtimeAPISocketPathFromValue(value, present)
}

func startRuntimeAPIFromEnvironment(log *logrus.Logger, snapshotter activeFlowSnapshotter) *runtimeAPI {
	socketPath, enabled, err := runtimeAPISocketPathFromEnvironment()
	if err != nil {
		if log != nil {
			log.WithError(err).Warn("Failed to configure runtime API; continuing without it")
		}
		return nil
	}
	if !enabled {
		return nil
	}
	api, err := startRuntimeAPI(socketPath, snapshotter)
	if err != nil {
		if log != nil {
			log.WithError(err).Warn("Failed to start runtime API; continuing without it")
		}
		return nil
	}
	if log != nil {
		log.WithField("socket", socketPath).Info("Started private runtime API")
	}
	return api
}

func startRuntimeAPI(socketPath string, snapshotter activeFlowSnapshotter) (*runtimeAPI, error) {
	if snapshotter == nil {
		return nil, fmt.Errorf("start runtime API: snapshotter is required")
	}
	if !filepath.IsAbs(socketPath) {
		return nil, fmt.Errorf("start runtime API: socket path must be absolute")
	}
	listener, err := listenRuntimeAPIUnix(socketPath)
	if err != nil {
		return nil, err
	}
	api := &runtimeAPI{
		listener:  listener,
		serveDone: make(chan error, 1),
	}
	api.server = &http.Server{
		Handler:           runtimeAPIHandler(snapshotter),
		ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout:      2 * time.Second,
		IdleTimeout:       15 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
	go func() {
		err := api.server.Serve(listener)
		if stderrors.Is(err, http.ErrServerClosed) || stderrors.Is(err, net.ErrClosed) {
			err = nil
		}
		api.serveDone <- err
	}()
	return api, nil
}

func listenRuntimeAPIUnix(socketPath string) (*net.UnixListener, error) {
	if info, err := os.Lstat(socketPath); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("start runtime API: %s exists and is not a Unix socket", socketPath)
		}
		live, err := runtimeSocketIsLive(socketPath)
		if err != nil {
			return nil, fmt.Errorf("probe runtime API socket %s: %w", socketPath, err)
		}
		if live {
			return nil, fmt.Errorf("start runtime API: %s is already serving", socketPath)
		}
		confirmed, err := os.Lstat(socketPath)
		if err != nil {
			if !os.IsNotExist(err) {
				return nil, fmt.Errorf("recheck stale runtime API socket %s: %w", socketPath, err)
			}
		} else {
			if !os.SameFile(info, confirmed) {
				return nil, fmt.Errorf("runtime API socket %s changed during stale check", socketPath)
			}
			if err := os.Remove(socketPath); err != nil {
				return nil, fmt.Errorf("remove stale runtime API socket %s: %w", socketPath, err)
			}
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("inspect runtime API socket %s: %w", socketPath, err)
	}

	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen runtime API on %s: %w", socketPath, err)
	}
	listener.SetUnlinkOnClose(false)
	cleanup := func() {
		_ = listener.Close()
		_ = os.Remove(socketPath)
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		cleanup()
		return nil, fmt.Errorf("set runtime API socket permissions on %s: %w", socketPath, err)
	}
	info, err := os.Lstat(socketPath)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("inspect runtime API socket %s: %w", socketPath, err)
	}
	if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		cleanup()
		return nil, fmt.Errorf("runtime API socket %s has unexpected mode %v", socketPath, info.Mode())
	}
	return listener, nil
}

func runtimeSocketIsLive(socketPath string) (bool, error) {
	conn, err := net.DialTimeout("unix", socketPath, 100*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return true, nil
	}
	if stderrors.Is(err, syscall.ECONNREFUSED) || stderrors.Is(err, syscall.ENOENT) {
		return false, nil
	}
	return false, err
}

func (a *runtimeAPI) Close(ctx context.Context) error {
	if a == nil {
		return nil
	}
	a.closeOnce.Do(func() {
		shutdownErr := a.server.Shutdown(ctx)
		listenerErr := a.listener.Close()
		if stderrors.Is(listenerErr, net.ErrClosed) {
			listenerErr = nil
		}
		var serveErr error
		select {
		case serveErr = <-a.serveDone:
		case <-ctx.Done():
			serveErr = ctx.Err()
		}
		a.closeErr = stderrors.Join(shutdownErr, listenerErr, serveErr)
	})
	return a.closeErr
}

func runtimeAPIHandler(snapshotter activeFlowSnapshotter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path != "/v1/connections" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		query, err := parseRuntimeAPIQuery(r.URL.RawQuery)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		page := snapshotter.SnapshotActiveFlows(query)
		if page.Items == nil {
			page.Items = []control.ActiveFlow{}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if err := json.NewEncoder(w).Encode(page); err != nil {
			return
		}
	})
}

func parseRuntimeAPIQuery(rawQuery string) (control.ActiveFlowQuery, error) {
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return control.ActiveFlowQuery{}, fmt.Errorf("invalid query string")
	}
	allowed := map[string]struct{}{
		"limit":    {},
		"offset":   {},
		"protocol": {},
		"q":        {},
	}
	for key, entries := range values {
		if _, ok := allowed[key]; !ok {
			return control.ActiveFlowQuery{}, fmt.Errorf("unknown query parameter %q", key)
		}
		if len(entries) != 1 {
			return control.ActiveFlowQuery{}, fmt.Errorf("query parameter %q must appear once", key)
		}
	}

	query := control.ActiveFlowQuery{Limit: runtimeAPIDefaultLimit}
	if raw := values.Get("limit"); raw != "" || values.Has("limit") {
		limit, err := strconv.Atoi(raw)
		if err != nil || limit < 0 {
			return control.ActiveFlowQuery{}, fmt.Errorf("limit must be a non-negative integer")
		}
		query.Limit = min(limit, runtimeAPIMaxLimit)
	}
	if raw := values.Get("offset"); raw != "" || values.Has("offset") {
		offset, err := strconv.Atoi(raw)
		if err != nil || offset < 0 {
			return control.ActiveFlowQuery{}, fmt.Errorf("offset must be a non-negative integer")
		}
		query.Offset = offset
	}
	if raw := values.Get("protocol"); raw != "" || values.Has("protocol") {
		protocol := strings.ToLower(strings.TrimSpace(raw))
		if protocol != "" && protocol != "tcp" && protocol != "udp" {
			return control.ActiveFlowQuery{}, fmt.Errorf("protocol must be tcp or udp")
		}
		query.Protocol = protocol
	}
	if raw := values.Get("q"); raw != "" || values.Has("q") {
		if len([]rune(raw)) > runtimeAPIMaxQueryRunes {
			return control.ActiveFlowQuery{}, fmt.Errorf("q must not exceed %d characters", runtimeAPIMaxQueryRunes)
		}
		query.Query = raw
	}
	return query, nil
}
