package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/xD0ri4nx/RaftStudy/internal/metrics"
	"github.com/xD0ri4nx/RaftStudy/internal/raft"
	raftpb "github.com/xD0ri4nx/RaftStudy/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

var nodeID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type config struct {
	id, peers, dataDir    string
	rpcListen, httpListen string
	snapshotThreshold     uint64
}

func main() {
	var cfg config
	flag.StringVar(&cfg.id, "id", "", "stable node ID")
	flag.StringVar(&cfg.rpcListen, "grpc-listen", "127.0.0.1:5001", "gRPC listen address")
	flag.StringVar(&cfg.httpListen, "http-listen", "127.0.0.1:8001", "HTTP listen address")
	flag.StringVar(&cfg.peers, "peers", "", "static members as id=rpcAddress@httpAddress, separated by commas")
	flag.StringVar(&cfg.dataDir, "data-dir", "", "persistent state directory (default ./data/<id>)")
	flag.Uint64Var(&cfg.snapshotThreshold, "snapshot-threshold", 64, "applied entries between snapshots")
	debug := flag.Bool("debug", false, "show Raft RPC and replication details")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

type peerAddress struct {
	rpc, http string
}

func parsePeers(raw, selfID string) (map[string]peerAddress, error) {
	peers := make(map[string]peerAddress)
	rpcAddresses := make(map[string]bool)
	httpAddresses := make(map[string]bool)
	if strings.TrimSpace(raw) == "" {
		return peers, nil
	}
	for _, spec := range strings.Split(raw, ",") {
		id, addresses, _ := strings.Cut(strings.TrimSpace(spec), "=")
		rpc, client, _ := strings.Cut(addresses, "@")
		peer := peerAddress{rpc: rpc, http: client}
		if !nodeID.MatchString(id) || !validAddress(rpc) || !validAddress(client) {
			return nil, fmt.Errorf("invalid member %q (expected id=rpcHost:port@httpHost:port)", spec)
		}
		if _, exists := peers[id]; exists || rpcAddresses[peer.rpc] || httpAddresses[peer.http] {
			return nil, fmt.Errorf("duplicate member %q", spec)
		}
		peers[id] = peer
		rpcAddresses[peer.rpc] = true
		httpAddresses[peer.http] = true
	}
	delete(peers, selfID) // the StatefulSet passes the same membership list to each ordinal
	return peers, nil
}

func validAddress(address string) bool {
	host, portText, err := net.SplitHostPort(address)
	port, portErr := strconv.Atoi(portText)
	return err == nil && host != "" && !strings.ContainsAny(host, "/?#@ \t\r\n") &&
		portErr == nil && port > 0 && port <= 65535
}

func run(ctx context.Context, cfg config, logger *slog.Logger) error {
	if !nodeID.MatchString(cfg.id) {
		return errors.New("-id must contain only letters, digits, underscores, or hyphens")
	}
	if cfg.dataDir == "" {
		cfg.dataDir = filepath.Join("data", cfg.id)
	}

	peers, err := parsePeers(cfg.peers, cfg.id)
	if err != nil {
		return err
	}
	clients := make(map[string]raftpb.RaftClient, len(peers))
	reconnect := backoff.DefaultConfig
	reconnect.BaseDelay = 50 * time.Millisecond
	reconnect.MaxDelay = 150 * time.Millisecond
	telemetry := metrics.New()
	var node *raft.Node
	for id, address := range peers {
		// Dialing on each reconnect resolves the StatefulSet hostname again after a pod restart.
		conn, err := grpc.NewClient("passthrough:///"+address.rpc,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{Backoff: reconnect, MinConnectTimeout: 250 * time.Millisecond}),
			grpc.WithUnaryInterceptor(telemetry.ObserveRPC(logger.With("node_id", cfg.id), func() raft.Status { return node.Status() })),
		)
		if err != nil {
			return fmt.Errorf("create connection to %s: %w", id, err)
		}
		defer func() { _ = conn.Close() }()
		clients[id] = raftpb.NewRaftClient(conn)
	}

	rpcListener, err := net.Listen("tcp", cfg.rpcListen)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	defer func() { _ = rpcListener.Close() }()
	httpListener, err := net.Listen("tcp", cfg.httpListen)
	if err != nil {
		return fmt.Errorf("listen for HTTP: %w", err)
	}
	defer func() { _ = httpListener.Close() }()

	node, err = raft.NewNode(cfg.id, cfg.dataDir, clients, cfg.snapshotThreshold, logger)
	if err != nil {
		return err
	}
	defer func() { _ = node.Close() }()
	rpcServer := grpc.NewServer(grpc.WaitForHandlers(true))
	raftpb.RegisterRaftServer(rpcServer, node)
	httpServer := &http.Server{
		Handler: routes(node, peers, telemetry.Handler(node)), ReadHeaderTimeout: time.Second,
		ReadTimeout: 2 * time.Second, WriteTimeout: 4 * time.Second, IdleTimeout: 30 * time.Second,
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	nodeDone := make(chan error, 1)
	serveErrors := make(chan error, 2)
	go func() { serveErrors <- rpcServer.Serve(rpcListener) }()
	go func() { serveErrors <- httpServer.Serve(httpListener) }()
	go func() { nodeDone <- node.Run(ctx) }()
	logger.Info("node listening", "node_id", cfg.id, "grpc", rpcListener.Addr(), "http", httpListener.Addr(), "data_dir", cfg.dataDir)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-serveErrors:
	case runErr = <-nodeDone:
		nodeDone = nil
	}
	shutdownCtx, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		_ = httpServer.Close()
		logger.Warn("HTTP shutdown timed out", "error", err)
	}
	rpcStopped := make(chan struct{})
	go func() {
		rpcServer.GracefulStop()
		close(rpcStopped)
	}()
	select {
	case <-rpcStopped:
	case <-shutdownCtx.Done():
		rpcServer.Stop()
		<-rpcStopped
	}
	cancel()
	if nodeDone != nil {
		if err := <-nodeDone; runErr == nil {
			runErr = err
		}
	}
	return runErr
}
