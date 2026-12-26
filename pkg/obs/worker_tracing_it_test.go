package obs

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// livingRecord does one activity per command and never ends by itself; it
// continues as new after the second.
func livingRecord(ctx workflow.Context, done int) error {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	commands := workflow.GetSignalChannel(ctx, "command")
	for {
		commands.Receive(ctx, nil)
		if err := workflow.ExecuteActivity(actx, "tracedActivity").Get(ctx, nil); err != nil {
			return err
		}
		if done++; done == 2 {
			return workflow.NewContinueAsNewError(ctx, livingRecord, done)
		}
	}
}

// Against a real dev server, opt-in as above: a record that is unloaded
// from the worker's memory and loaded again exports no span over its life,
// and everything it does hangs under the one span that started it. A run
// keeps its bar.
func TestARecordsWorkIsTracedUnderItsStart(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	tracing, err := tracingWith(tracer, "tracedWorkflow")
	require.NoError(t, err)
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{Interceptors: []interceptor.ClientInterceptor{TraceStarts(tracing)}},
		LogLevel:      "error",
	})
	require.NoError(t, err)
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()
	w := worker.New(cl, "records-it", worker.Options{Interceptors: []interceptor.WorkerInterceptor{tracing}})
	w.RegisterWorkflow(tracedWorkflow)
	w.RegisterWorkflow(livingRecord)
	w.RegisterActivity(tracedActivity)
	require.NoError(t, w.Start())
	defer w.Stop()

	activities := func(workflowID string) []sdktrace.ReadOnlySpan {
		var out []sdktrace.ReadOnlySpan
		for _, s := range recorder.Ended() {
			if s.Name() == "RunActivity:tracedActivity" && attributeOf(s, "temporalWorkflowID") == workflowID {
				out = append(out, s)
			}
		}
		return out
	}
	_, err = cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: "records-it", ID: "docker/pg"}, livingRecord, 0)
	require.NoError(t, err)
	for i := 1; i <= 4; i++ {
		require.NoError(t, cl.SignalWorkflow(ctx, "docker/pg", "", "command", nil))
		require.Eventually(t, func() bool { return len(activities("docker/pg")) == i }, 20*time.Second, 50*time.Millisecond, "command %d", i)
		worker.PurgeStickyWorkflowCache()
	}
	run, err := cl.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: "records-it", ID: "run/r"}, tracedWorkflow)
	require.NoError(t, err)
	require.NoError(t, run.Get(ctx, nil))
	require.Eventually(t, func() bool { return runWorkflow(recorder.Ended(), "run/r") != nil }, 20*time.Second, 50*time.Millisecond, "a run keeps its span")

	ended := recorder.Ended()
	require.Nil(t, spanNamed(ended, "RunWorkflow:livingRecord", "docker/pg"), "a span over the life of a record")
	byID := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range ended {
		byID[s.SpanContext().SpanID().String()] = s
	}
	start := spanNamed(ended, "StartWorkflow:livingRecord", "docker/pg")
	require.NotNil(t, start)
	for i, s := range activities("docker/pg") {
		require.Equal(t, start.SpanContext().TraceID(), s.SpanContext().TraceID(), "activity %d is in the record's trace", i+1)
		scheduled := byID[s.Parent().SpanID().String()]
		require.NotNil(t, scheduled, "activity %d hangs under a span that was never exported", i+1)
		require.Equal(t, start.SpanContext().SpanID(), scheduled.Parent().SpanID(), "activity %d was scheduled by %q", i+1, scheduled.Name())
	}
}
