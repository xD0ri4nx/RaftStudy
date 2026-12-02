package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/xD0ri4nx/RaftStudy/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type Metrics struct {
	rpc *prometheus.HistogramVec
}

func New() *Metrics {
	return &Metrics{rpc: prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "raft_rpc_duration_seconds",
		Help:    "Duration of outbound Raft gRPC calls, including errors.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .075, .1, .125, .15, .175, .2, .25, .35, .5},
	}, []string{"rpc_type", "code"})}
}

func (m *Metrics) ObserveRPC(logger *slog.Logger, current func() raft.Status) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		_, name, _ := strings.Cut(strings.TrimPrefix(method, "/"), "/")
		start := time.Now()
		err := invoke(ctx, method, req, reply, conn, opts...)
		m.rpc.WithLabelValues(name, status.Code(err).String()).Observe(time.Since(start).Seconds())
		if err != nil {
			logger.Debug("peer RPC failed", "term", current().Term, "rpc_type", name, "peer", conn.Target(), "error", err)
		}
		return err
	}
}

type stateCollector struct {
	node                                                    *raft.Node
	term, role, commit, applied, elections, snapshot, ready *prometheus.Desc
}

func (m *Metrics) Handler(node *raft.Node) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(m.rpc, &stateCollector{
		node:      node,
		term:      prometheus.NewDesc("raft_current_term", "Current Raft term.", nil, nil),
		role:      prometheus.NewDesc("raft_node_role", "One-hot Raft role.", []string{"role"}, nil),
		commit:    prometheus.NewDesc("raft_commit_index", "Highest committed index.", nil, nil),
		applied:   prometheus.NewDesc("raft_applied_index", "Highest applied index.", nil, nil),
		elections: prometheus.NewDesc("raft_elections_total", "Elections started by this process.", nil, nil),
		snapshot:  prometheus.NewDesc("raft_snapshot_index", "Last index included in the persisted snapshot.", nil, nil),
		ready:     prometheus.NewDesc("raft_ready", "Node has recent evidence of an active quorum.", nil, nil),
	})
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}

func (c *stateCollector) Describe(out chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.term, c.role, c.commit, c.applied, c.elections, c.snapshot, c.ready} {
		out <- desc
	}
}

func (c *stateCollector) Collect(out chan<- prometheus.Metric) {
	s := c.node.Status()
	gauge := func(desc *prometheus.Desc, value float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
	}
	gauge(c.term, float64(s.Term))
	gauge(c.commit, float64(s.CommitIndex))
	gauge(c.applied, float64(s.LastApplied))
	gauge(c.snapshot, float64(s.SnapshotIndex))
	gauge(c.ready, indicator(s.Ready))
	for _, role := range []raft.Role{raft.Follower, raft.Candidate, raft.Leader} {
		gauge(c.role, indicator(s.Role == role), strings.ToLower(string(role)))
	}
	out <- prometheus.MustNewConstMetric(c.elections, prometheus.CounterValue, float64(s.Elections))
}

func indicator(enabled bool) float64 {
	if enabled {
		return 1
	}
	return 0
}
