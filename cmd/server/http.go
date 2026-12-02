package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/xD0ri4nx/RaftStudy/internal/raft"
)

const proposalTimeout = 2 * time.Second

func routes(node *raft.Node, peers map[string]peerAddress, metrics http.Handler) http.Handler {
	mux := http.NewServeMux()
	probe := func(check func() bool) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			if !check() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, "ok\n")
		}
	}
	mux.HandleFunc("GET /healthz", probe(node.Healthy))
	mux.HandleFunc("GET /readyz", probe(func() bool { return node.Status().Ready }))
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, node.Status())
	})
	mux.Handle("GET /metrics", metrics)

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, raft.MaxValueBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "value exceeds 16384 bytes", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "invalid request body", http.StatusBadRequest)
			}
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), proposalTimeout)
		defer cancel()
		index, leader, err := node.Put(ctx, r.PathValue("key"), string(body))
		if err != nil {
			clientError(w, r, peers, leader, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]uint64{"index": index})
	})

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		if !raft.ValidKey(key) {
			clientError(w, r, peers, "", raft.ErrInvalidValue)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), proposalTimeout)
		defer cancel()
		value, found, leader, err := node.Read(ctx, key)
		if err != nil {
			clientError(w, r, peers, leader, err)
			return
		}
		writeValue(w, value, found)
	})

	mux.HandleFunc("GET /local/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, found := node.LocalValue(r.PathValue("key"))
		writeValue(w, value, found)
	})
	return mux
}

func clientError(w http.ResponseWriter, r *http.Request, peers map[string]peerAddress, leader string, err error) {
	if errors.Is(err, raft.ErrInvalidValue) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if peer, known := peers[leader]; errors.Is(err, raft.ErrNotLeader) && known {
		target := r.URL.ResolveReference(&url.URL{Scheme: "http", Host: peer.http, Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery})
		http.Redirect(w, r, target.String(), http.StatusTemporaryRedirect)
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		http.Error(w, "commit timed out; outcome unknown", http.StatusGatewayTimeout)
		return
	}
	http.Error(w, "leader or quorum unavailable", http.StatusServiceUnavailable)
}

func writeValue(w http.ResponseWriter, value string, found bool) {
	w.Header().Set("Cache-Control", "no-store")
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = io.WriteString(w, value)
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
