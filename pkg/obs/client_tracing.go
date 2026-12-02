package obs

import (
	"context"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
)

// TraceStarts narrows the Temporal tracing interceptor to the client
// calls that can START a workflow. A start carries the caller's span into
// the workflow's headers, so a record started from a run continues the
// run's trace. Every other call — the describe polls, signals, updates,
// cancels — passes through untouched: records are polled every few
// seconds and a span per poll would bury the traces, while a parent set
// at start is never changed by a later signal.
func TraceStarts(tracing interceptor.ClientInterceptor) interceptor.ClientInterceptor {
	return &startTracer{tracing: tracing}
}

type startTracer struct {
	interceptor.ClientInterceptorBase
	tracing interceptor.ClientInterceptor
}

func (s *startTracer) InterceptClient(next interceptor.ClientOutboundInterceptor) interceptor.ClientOutboundInterceptor {
	return &startsOnly{
		ClientOutboundInterceptorBase: interceptor.ClientOutboundInterceptorBase{Next: next},
		traced:                        s.tracing.InterceptClient(next),
	}
}

// startsOnly forwards the starting calls through the tracing chain, both
// built over the same next: the traced chain spans and then calls next
// itself.
type startsOnly struct {
	interceptor.ClientOutboundInterceptorBase
	traced interceptor.ClientOutboundInterceptor
}

func (s *startsOnly) ExecuteWorkflow(ctx context.Context, in *interceptor.ClientExecuteWorkflowInput) (client.WorkflowRun, error) {
	return s.traced.ExecuteWorkflow(ctx, in)
}

func (s *startsOnly) SignalWithStartWorkflow(ctx context.Context, in *interceptor.ClientSignalWithStartWorkflowInput) (client.WorkflowRun, error) {
	return s.traced.SignalWithStartWorkflow(ctx, in)
}
