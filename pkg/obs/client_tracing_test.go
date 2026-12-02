package obs

import (
	"context"
	"slices"
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
)

// Only the calls that can start a workflow reach the tracing chain;
// everything else goes straight to Temporal.
func TestTraceStarts(t *testing.T) {
	t.Parallel()
	var traced, wire []string
	out := TraceStarts(&countingClient{calls: &traced}).InterceptClient(&countingOutbound{calls: &wire})
	ctx := context.Background()

	_, _ = out.ExecuteWorkflow(ctx, &interceptor.ClientExecuteWorkflowInput{})
	_, _ = out.SignalWithStartWorkflow(ctx, &interceptor.ClientSignalWithStartWorkflowInput{})
	_, _ = out.QueryWorkflow(ctx, &interceptor.ClientQueryWorkflowInput{})
	_ = out.SignalWorkflow(ctx, &interceptor.ClientSignalWorkflowInput{})
	_ = out.CancelWorkflow(ctx, &interceptor.ClientCancelWorkflowInput{})
	_, _ = out.UpdateWorkflow(ctx, &interceptor.ClientUpdateWorkflowInput{})

	if want := []string{"start", "signal-with-start"}; !slices.Equal(traced, want) {
		t.Fatalf("traced %v, want exactly %v", traced, want)
	}
	if want := []string{"start", "signal-with-start", "query", "signal", "cancel", "update"}; !slices.Equal(wire, want) {
		t.Fatalf("reached Temporal as %v, want %v", wire, want)
	}
}

// countingClient stands where the tracing interceptor stands.
type countingClient struct {
	interceptor.ClientInterceptorBase
	calls *[]string
}

func (c *countingClient) InterceptClient(next interceptor.ClientOutboundInterceptor) interceptor.ClientOutboundInterceptor {
	return &countingOutbound{ClientOutboundInterceptorBase: interceptor.ClientOutboundInterceptorBase{Next: next}, calls: c.calls}
}

// countingOutbound records each call and forwards it; without a next it
// stands where Temporal stands, the end of the chain.
type countingOutbound struct {
	interceptor.ClientOutboundInterceptorBase
	calls *[]string
}

func (o *countingOutbound) ExecuteWorkflow(ctx context.Context, in *interceptor.ClientExecuteWorkflowInput) (client.WorkflowRun, error) {
	*o.calls = append(*o.calls, "start")
	if o.Next == nil {
		return nil, nil
	}
	return o.Next.ExecuteWorkflow(ctx, in)
}

func (o *countingOutbound) SignalWithStartWorkflow(ctx context.Context, in *interceptor.ClientSignalWithStartWorkflowInput) (client.WorkflowRun, error) {
	*o.calls = append(*o.calls, "signal-with-start")
	if o.Next == nil {
		return nil, nil
	}
	return o.Next.SignalWithStartWorkflow(ctx, in)
}

func (o *countingOutbound) QueryWorkflow(ctx context.Context, in *interceptor.ClientQueryWorkflowInput) (converter.EncodedValue, error) {
	*o.calls = append(*o.calls, "query")
	if o.Next == nil {
		return nil, nil
	}
	return o.Next.QueryWorkflow(ctx, in)
}

func (o *countingOutbound) SignalWorkflow(ctx context.Context, in *interceptor.ClientSignalWorkflowInput) error {
	*o.calls = append(*o.calls, "signal")
	if o.Next == nil {
		return nil
	}
	return o.Next.SignalWorkflow(ctx, in)
}

func (o *countingOutbound) CancelWorkflow(ctx context.Context, in *interceptor.ClientCancelWorkflowInput) error {
	*o.calls = append(*o.calls, "cancel")
	if o.Next == nil {
		return nil
	}
	return o.Next.CancelWorkflow(ctx, in)
}

func (o *countingOutbound) UpdateWorkflow(ctx context.Context, in *interceptor.ClientUpdateWorkflowInput) (client.WorkflowUpdateHandle, error) {
	*o.calls = append(*o.calls, "update")
	if o.Next == nil {
		return nil, nil
	}
	return o.Next.UpdateWorkflow(ctx, in)
}
