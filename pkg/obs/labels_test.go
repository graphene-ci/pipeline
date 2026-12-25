package obs

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/log/global"
	collector "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// The machine's labels ride on the resource, so a scraped reading of a
// container carries them like any other signal of the machine.
func TestSetupPutsTheMachinesLabelsOnShippedSeries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	receiver := &metricReceiver{}
	server := grpc.NewServer()
	collector.RegisterMetricsServiceServer(server, receiver)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	oldMetrics, oldTraces, oldLogs := otel.GetMeterProvider(), otel.GetTracerProvider(), global.GetLoggerProvider()
	t.Cleanup(func() {
		otel.SetMeterProvider(oldMetrics)
		otel.SetTracerProvider(oldTraces)
		global.SetLoggerProvider(oldLogs)
	})
	t.Setenv("GRAPHENE_ADDRESS", listener.Addr().String())
	t.Setenv("GRAPHENE_INSECURE", "true")
	t.Setenv("GRAPHENE_ROLE", "machine")
	t.Setenv("GRAPHENE_AGENT_ID", "x-1")
	t.Setenv("GRAPHENE_AGENT_LABELS", `{"role":"db"}`)
	shutdown, err := Setup(ctx, FromEnv())
	require.NoError(t, err)
	require.NoError(t, Ship(WithEntity(ctx, "docker/node-exporter"), Series{Name: "node_cpu_seconds_total", Kind: CounterSeries, Points: []Sample{{At: time.Now(), Value: 1}}}))
	receiver.mu.Lock()
	require.NotEmpty(t, receiver.requests)
	got := attrsOf(receiver.requests[0].GetResourceMetrics()[0].GetResource())
	receiver.mu.Unlock()
	require.Equal(t, "db", got["graphene.label.role"])
	require.Equal(t, "x-1", got[AttrAgent])
	_ = shutdown(ctx)
}

// A workload's telemetry gets its machine's labels, and a role the tool
// claims for itself is dropped.
func TestReceiverStampsTheMachinesLabels(t *testing.T) {
	t.Parallel()
	r := &Receiver{cfg: Config{Namespace: "ns", RunId: "r-1", AgentId: "x-1", Labels: map[string]string{"role": "db"}}}
	got := r.stamp(&resourcepb.Resource{Attributes: []*commonpb.KeyValue{
		str("service.name", "tool"), str("graphene.label.role", "client"), str("graphene.label.forged", "yes"),
	}})
	require.Len(t, got.GetAttributes(), 6, "service, namespace, run, agent, role, one label")
	attrs := attrsOf(got)
	require.Equal(t, "db", attrs["graphene.label.role"])
	require.NotContains(t, attrs, "graphene.label.forged")
	require.Equal(t, "tool", attrs["service.name"])
}
