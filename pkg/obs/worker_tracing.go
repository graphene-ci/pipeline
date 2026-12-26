package obs

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/trace"
	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"go.temporal.io/sdk/interceptor"
)

// Tracing is the Temporal tracing interceptor of a Graphene process, for
// its client and its workers. run is the workflow type of the run this
// process serves, "" where it serves only records.
//
// A run has an end, and its RunWorkflow span is the bar the whole run lies
// under. A record has none: it stays open for weeks, and the SDK ends the
// span whenever the workflow leaves the worker's memory, not when it is
// over. Every unload of every record exported one more span with an id of
// its own, each reaching from the record's birth to that moment, and a
// store that files spans by their start had long stopped keeping that day.
// So a record gets no such span. What it does — the activities, the
// commands it handles — continues the span that started it, one parent
// that stays the same however often the record is loaded again.
func Tracing(run string) (interceptor.Interceptor, error) {
	return tracingWith(nil, run)
}

func tracingWith(tracer trace.Tracer, run string) (interceptor.Interceptor, error) {
	return temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{
		Tracer: tracer,
		SpanStarter: func(ctx context.Context, t trace.Tracer, name string, opts ...trace.SpanStartOption) trace.Span {
			if workflowType, ok := workflowSpan(name); ok && (run == "" || workflowType != run) {
				// The parent itself, as a span that records nothing: what the
				// workflow opens under it becomes the parent's child.
				return trace.SpanFromContext(ctx)
			}
			_, span := t.Start(ctx, name, opts...)
			return span
		},
	})
}

// workflowSpan reads the workflow type off the name of a span that covers
// a whole workflow.
func workflowSpan(name string) (string, bool) { return strings.CutPrefix(name, "RunWorkflow:") }
