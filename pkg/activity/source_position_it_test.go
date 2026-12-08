package activity_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	pa "github.com/graphene-ci/pipeline/pkg/activity"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/obs"
	"github.com/graphene-ci/pipeline/pkg/pipeline"
	"github.com/graphene-ci/pipeline/pkg/wire"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestSourcePositionOnTemporal(t *testing.T) {
	t.Parallel()
	if os.Getenv("GRAPHENE_TEMPORAL_IT") != "1" {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	rec := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	tracing, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{Tracer: provider.Tracer("test")})
	require.NoError(t, err)
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{ExistingPath: os.Getenv("TEMPORAL_CLI"), LogLevel: "error"})
	require.NoError(t, err)
	defer func() { require.NoError(t, srv.Stop()) }()
	cl := srv.Client()
	opts := worker.Options{Interceptors: []interceptor.WorkerInterceptor{tracing, &obs.Interceptor{}}}
	run := worker.New(cl, wire.RunQueue("positions"), opts)
	machine := worker.New(cl, wire.AgentRunQueue("host", "positions"), opts)
	server := worker.New(cl, wire.ServerQueue, opts)
	run.RegisterWorkflow(positionWorkflow)
	machine.RegisterActivityWithOptions(positionBody, activity.RegisterOptions{Name: "probe"})
	server.RegisterActivityWithOptions(func(context.Context, wire.EnsureContainerRequest) error { return nil }, activity.RegisterOptions{Name: wire.EnsureContainerActivity})
	for _, w := range []worker.Worker{run, machine, server} {
		require.NoError(t, w.Start())
		defer w.Stop()
	}
	handle, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/positions", TaskQueue: wire.RunQueue("positions")}, positionWorkflow)
	require.NoError(t, err)
	require.NoError(t, handle.Get(ctx, nil))

	var probes, ensures []map[attribute.Key]attribute.Value
	var statuses []codes.Code
	for _, span := range rec.Ended() {
		attrs := map[attribute.Key]attribute.Value{}
		for _, kv := range span.Attributes() {
			attrs[kv.Key] = kv.Value
		}
		switch span.Name() {
		case "RunActivity:probe":
			probes = append(probes, attrs)
			statuses = append(statuses, span.Status().Code)
		case "RunActivity:" + wire.EnsureContainerActivity:
			ensures = append(ensures, attrs)
		}
	}
	require.Len(t, probes, 4)
	require.Equal(t, []codes.Code{codes.Error, codes.Unset, codes.Unset, codes.Unset}, statuses)
	require.Len(t, ensures, 3)
	checkPosition := func(attrs map[attribute.Key]attribute.Value, file string, line, column int64) {
		t.Helper()
		require.Equal(t, attribute.StringValue(file), attrs["code.file.path"])
		require.Equal(t, attribute.Int64Value(line), attrs["code.line.number"])
		require.Equal(t, attribute.Int64Value(column), attrs["code.column.number"])
	}
	checkPosition(probes[0], "bench/main.star", 7, 3)
	checkPosition(probes[1], "bench/main.star", 7, 3)
	checkPosition(probes[2], "bench/other.star", 11, 5)
	require.NotEmpty(t, probes[0]["temporalActivityID"].AsString())
	require.Equal(t, probes[0]["temporalActivityID"], probes[1]["temporalActivityID"])
	require.NotEqual(t, probes[1]["temporalActivityID"], probes[2]["temporalActivityID"])
	for _, attrs := range append(ensures, probes[3]) {
		for _, k := range []attribute.Key{"code.file.path", "code.line.number", "code.column.number"} {
			require.NotContains(t, attrs, k)
		}
	}
}

func positionWorkflow(ctx workflow.Context) error {
	pctx := pipeline.Context{Context: ctx}
	target := positionAgent("host")
	if _, err := pa.Activity(pctx, target, pa.Fn("probe", positionBody, false), pa.WithSourcePosition(pa.SourcePosition{File: "/tmp/private.star", Line: 1, Column: 1})); err == nil {
		return errors.New("invalid position was accepted")
	}
	if _, err := pa.Activity(pctx, target, pa.Fn("probe", positionBody, true), pa.WithMaxAttempts(2), pa.WithSourcePosition(pa.SourcePosition{File: "bench/main.star", Line: 7, Column: 3})); err != nil {
		return err
	}
	if _, err := pa.Activity(pctx, target, pa.Fn("probe", positionBody, false), pa.WithSourcePosition(pa.SourcePosition{File: "bench/other.star", Line: 11, Column: 5})); err != nil {
		return err
	}
	_, err := pa.Activity(pctx, target, pa.Fn("probe", positionBody, false))
	return err
}

func positionBody(ctx context.Context, retry bool) (bool, error) {
	if retry && activity.GetInfo(ctx).Attempt == 1 {
		return false, errors.New("retry once")
	}
	return true, nil
}

type positionAgent id.AgentId

func (a positionAgent) AgentId() id.AgentId { return id.AgentId(a) }
