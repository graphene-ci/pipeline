package obs

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/client"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func tracedWorkflow(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	return workflow.ExecuteActivity(ctx, "tracedActivity").Get(ctx, nil)
}

func waitWorkflow(ctx workflow.Context) error {
	workflow.GetSignalChannel(ctx, "go").Receive(ctx, nil)
	return nil
}

func tracedActivity(context.Context) error { return nil }

// Against a real dev server: a workflow started under a span continues
// its trace, a start from a detached context begins a root, and a signal
// opens no client span. Opt in with GRAPHENE_TEMPORAL_IT=1 and
// TEMPORAL_CLI pointing at the Temporal CLI.
func TestTraceStartsOnTemporal(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	recorder := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("test")
	tracing, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{Tracer: tracer})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  os.Getenv("TEMPORAL_CLI"),
		ClientOptions: &client.Options{Interceptors: []interceptor.ClientInterceptor{TraceStarts(tracing)}},
		LogLevel:      "error",
	})
	if err != nil {
		t.Fatalf("start dev server: %v", err)
	}
	defer func() { _ = srv.Stop() }()
	cl := srv.Client()
	w := worker.New(cl, "tracing-it", worker.Options{Interceptors: []interceptor.WorkerInterceptor{tracing}})
	w.RegisterWorkflow(tracedWorkflow)
	w.RegisterWorkflow(waitWorkflow)
	w.RegisterActivity(tracedActivity)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	underCtx, caller := tracer.Start(ctx, "caller")
	under, err := cl.ExecuteWorkflow(underCtx, client.StartWorkflowOptions{TaskQueue: "tracing-it", ID: "under-caller"}, tracedWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	if err := under.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	caller.End()

	detached := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	root, err := cl.ExecuteWorkflow(detached, client.StartWorkflowOptions{TaskQueue: "tracing-it", ID: "root"}, tracedWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}

	signalCtx, signaler := tracer.Start(ctx, "signaler")
	waiting, err := cl.ExecuteWorkflow(trace.ContextWithSpanContext(signalCtx, trace.SpanContext{}), client.StartWorkflowOptions{TaskQueue: "tracing-it", ID: "waiting"}, waitWorkflow)
	if err != nil {
		t.Fatal(err)
	}
	if err := cl.SignalWorkflow(signalCtx, "waiting", "", "go", nil); err != nil {
		t.Fatal(err)
	}
	if err := waiting.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}
	signaler.End()

	// The worker ends a workflow's span just after the run completes.
	deadline := time.Now().Add(30 * time.Second)
	for runWorkflow(recorder.Ended(), "under-caller") == nil || runWorkflow(recorder.Ended(), "root") == nil {
		if time.Now().After(deadline) {
			t.Fatalf("workflow spans missing: %s", names(recorder.Ended()))
		}
		time.Sleep(100 * time.Millisecond)
	}
	ended := recorder.Ended()
	continued := runWorkflow(ended, "under-caller")
	if continued.Parent().TraceID() != caller.SpanContext().TraceID() {
		t.Fatalf("the workflow started under the caller is in trace %s, want the caller's %s", continued.Parent().TraceID(), caller.SpanContext().TraceID())
	}
	started := spanNamed(ended, "StartWorkflow:tracedWorkflow", "under-caller")
	if started == nil || continued.Parent().SpanID() != started.SpanContext().SpanID() {
		t.Fatal("the workflow is not a child of its own start")
	}
	if activitySpan := spanNamed(ended, "RunActivity:tracedActivity", "under-caller"); activitySpan == nil || activitySpan.Parent().TraceID() != caller.SpanContext().TraceID() {
		t.Fatal("the activity is not in the caller's trace")
	}
	// A detached start is its own trace: the client's start span is the
	// root and the workflow continues it.
	if rootStart := spanNamed(ended, "StartWorkflow:tracedWorkflow", "root"); rootStart == nil || rootStart.Parent().IsValid() {
		t.Fatalf("a detached start is not a root: %+v", rootStart)
	}
	if isolated := runWorkflow(ended, "root"); isolated.Parent().SpanID() != spanNamed(ended, "StartWorkflow:tracedWorkflow", "root").SpanContext().SpanID() {
		t.Fatal("the detached workflow does not continue its own start")
	}
	if spanNamed(ended, "SignalWorkflow:go", "waiting") != nil {
		t.Fatal("a signal opened a client span")
	}
	if waited := spanNamed(ended, "StartWorkflow:waitWorkflow", "waiting"); waited == nil || waited.Parent().IsValid() {
		t.Fatal("the waiting workflow's start from a detached context is not a root")
	}
}

// runWorkflow finds the RunWorkflow span of the workflow with that id.
func runWorkflow(spans []sdktrace.ReadOnlySpan, workflowID string) sdktrace.ReadOnlySpan {
	return spanNamed(spans, "RunWorkflow:tracedWorkflow", workflowID)
}

func spanNamed(spans []sdktrace.ReadOnlySpan, name, workflowID string) sdktrace.ReadOnlySpan {
	for _, s := range spans {
		if s.Name() == name && attributeOf(s, "temporalWorkflowID") == workflowID {
			return s
		}
	}
	return nil
}

func attributeOf(s sdktrace.ReadOnlySpan, key string) string {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.String()
		}
	}
	return ""
}

func names(spans []sdktrace.ReadOnlySpan) string {
	out := ""
	for _, s := range spans {
		out += s.Name() + " "
	}
	return out
}
