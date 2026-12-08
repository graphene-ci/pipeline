package obs

import (
	"context"

	"github.com/graphene-ci/pipeline/internal/activitysource"
	semconv "go.opentelemetry.io/otel/semconv/v1.39.0"
	"go.opentelemetry.io/otel/trace"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/workflow"
)

func (*Interceptor) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &sourceInbound{WorkflowInboundInterceptorBase: interceptor.WorkflowInboundInterceptorBase{Next: next}}
}

type sourceInbound struct {
	interceptor.WorkflowInboundInterceptorBase
}

func (i *sourceInbound) Init(next interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&sourceOutbound{WorkflowOutboundInterceptorBase: interceptor.WorkflowOutboundInterceptorBase{Next: next}})
}

type sourceOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
}

func (o *sourceOutbound) ExecuteActivity(ctx workflow.Context, name string, args ...any) workflow.Future {
	if p := activitysource.FromWorkflow(ctx); p.Valid() {
		header := interceptor.WorkflowHeader(ctx)
		if header != nil {
			// The same Temporal header is delivered on every attempt.
			payload, err := converter.GetDefaultDataConverter().ToPayload(p)
			if err != nil {
				future, set := workflow.NewFuture(ctx)
				set.SetError(err)
				return future
			}
			header[activitysource.Header] = payload
		}
	}
	return o.Next.ExecuteActivity(ctx, name, args...)
}

func markActivitySource(ctx context.Context, span trace.Span) {
	payload := interceptor.Header(ctx)[activitysource.Header]
	if payload == nil {
		return
	}
	var p activitysource.Position
	if converter.GetDefaultDataConverter().FromPayload(payload, &p) != nil || !p.Valid() {
		return
	}
	span.SetAttributes(semconv.CodeFilePath(p.File), semconv.CodeLineNumber(p.Line), semconv.CodeColumnNumber(p.Column))
}
