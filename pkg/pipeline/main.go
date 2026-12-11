package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	temporalotel "go.temporal.io/sdk/contrib/opentelemetry"
	"google.golang.org/protobuf/encoding/protojson"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	entity "github.com/graphene-ci/temporal-entity/pkg/entity"

	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/manifest"
	"github.com/graphene-ci/pipeline/pkg/obs"
	"github.com/graphene-ci/pipeline/pkg/trigger"
	"github.com/graphene-ci/pipeline/pkg/wire"
	"github.com/graphene-ci/pipeline/pkg/workerapi"
)

// Main is the entry point of a pipeline binary: one main == one
// pipeline. The pipeline function is an ordinary function of Context and
// typed Params — the params type is the source of the UI form and submit
// validation; its workflow type on the wire is the pipeline id, never
// the Go function name.
//
// The role and the wiring come from the environment (set by the server
// or the agent when launching this binary as a container, or by the CLI
// for an inplace run):
//   - "run" (default) — the run worker: executes the pipeline workflow
//     and run-local activities;
//   - "machine" — the per-(agent × run) container hosted by the agent:
//     executes the activities targeted at that agent.
//
// Before serving, every role walks the pipeline function once in a
// recording pass to discover inline activity declarations — that is how
// a body written next to its call site reaches the machine container
// without a registration list. Declare activities unconditionally
// (not behind branches on runtime values): the pass sees the zero-value
// path.
func Main[P, R any](pipelineId id.PipelineId, fn func(Context, P) (R, error), opts ...MainOption) {
	if err := serve(pipelineId, fn, opts...); err != nil {
		fmt.Fprintln(os.Stderr, "pipeline:", err)
		os.Exit(1)
	}
}

// MainOption declares pipeline-level properties: triggers and the
// concurrency policy. They travel in the manifest; a push applies them.
type MainOption func(*mainConfig)

type mainConfig struct {
	triggers    []trigger.T
	concurrency string
}

// Concurrency policies for AUTOMATIC starts (triggers). A manual start
// against a live run under Queue is refused with a clear error.
const (
	// Queue defers a firing until the live run finishes (at most one
	// pending — cron semantics, no pile-up). The default.
	Queue = "queue"
	// CancelPrevious cancels the live run and starts the new one.
	CancelPrevious = "cancel-previous"
	// Parallel starts regardless.
	Parallel = "parallel"
)

// WithTriggers declares what starts runs besides a human.
func WithTriggers(triggers ...trigger.T) MainOption {
	return func(c *mainConfig) { c.triggers = append(c.triggers, triggers...) }
}

// WithConcurrency sets the policy for automatic starts.
func WithConcurrency(policy string) MainOption {
	return func(c *mainConfig) { c.concurrency = policy }
}

func serve[P, R any](pipelineId id.PipelineId, fn func(Context, P) (R, error), opts ...MainOption) error {
	if err := pipelineId.Validate(); err != nil {
		return err
	}
	var mc mainConfig
	for _, o := range opts {
		o(&mc)
	}
	switch mc.concurrency {
	case "", Queue, CancelPrevious, Parallel:
	default:
		return fmt.Errorf("concurrency %q: want %s, %s or %s", mc.concurrency, Queue, CancelPrevious, Parallel)
	}
	declaredTriggers, err := trigger.Build(mc.triggers)
	if err != nil {
		return err
	}
	// A trigger starts THIS pipeline: its declared params must fit the
	// pipeline's own params type. Checked here, where P is known — a
	// drifted declaration fails the binary at startup/push, not the
	// scheduled run.
	for _, tr := range declaredTriggers {
		if len(tr.GetParams()) == 0 {
			continue
		}
		dec := json.NewDecoder(bytes.NewReader(tr.GetParams()))
		dec.DisallowUnknownFields()
		var p P
		if err := dec.Decode(&p); err != nil {
			return fmt.Errorf("trigger %q: params do not fit the pipeline's params type: %w", tr.GetName(), err)
		}
	}
	definition, err := Prepare(pipelineId, fn)
	if err != nil {
		return err
	}

	rec := definition.rec

	// The manifest: what this binary IS, straight from the recording
	// pass. GRAPHENE_MANIFEST=1 dumps it and exits — the no-server way
	// to inspect a pipeline.
	m, err := manifest.Build[P, R](string(pipelineId), rec.activityNames(), rec.kindNames(),
		declaredTriggers, mc.concurrency, rec.planGraph(), rec.kindDeclList()...)
	if err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	manifestJSON, err := protojson.Marshal(m)
	if err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	if dump, _ := strconv.ParseBool(os.Getenv("GRAPHENE_MANIFEST")); dump {
		fmt.Println(string(manifestJSON))
		return nil
	}

	// The binary manages its own pipeline: push and run are subcommands
	// of the user's binary, not of a separate CLI.
	if handled, err := runCLI[P](pipelineId, manifestJSON); handled {
		return err
	}

	role := os.Getenv(wire.EnvRole)
	if role == "" {
		role = "run"
	}
	runId, err := id.ParseRunId(os.Getenv(wire.EnvRunId))
	if err != nil {
		return fmt.Errorf("%s: %w", wire.EnvRunId, err)
	}

	copts := client.Options{HostPort: os.Getenv(wire.EnvAddress), Logger: sdkLogger()}
	// The namespace is the run's isolation unit, symmetric to Temporal's.
	if namespace := os.Getenv(wire.EnvNamespace); namespace != "" {
		copts.Namespace = namespace
	}
	// The address is the server's gRPC proxy — the single door; the
	// run-scoped token authenticates every Temporal call through it.
	if token := os.Getenv(wire.EnvToken); token != "" {
		copts.Credentials = client.NewAPIKeyStaticCredentials(token)
	}
	if insecure, _ := strconv.ParseBool(os.Getenv(wire.EnvInsecure)); insecure {
		copts.ConnectionOptions.TLSDisabled = true
	}
	// Observability: OTLP exporters at the same door, the graphene
	// correlation attributes on every signal, the tracing interceptor
	// spanning workflow and activities — all wired here, zero user code.
	shutdownObs, err := obs.Setup(context.Background(), obs.FromEnv())
	if err != nil {
		return fmt.Errorf("observability: %w", err)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownObs(flushCtx)
	}()
	tracing, err := temporalotel.NewTracingInterceptor(temporalotel.TracerOptions{})
	if err != nil {
		return fmt.Errorf("tracing interceptor: %w", err)
	}
	// A record this process starts — an agent, a container, a volume —
	// continues the trace of the activity that declares it. Only starts
	// are traced: the describe polls and the signals are not.
	copts.Interceptors = []interceptor.ClientInterceptor{obs.TraceStarts(tracing)}

	c, err := client.Dial(copts)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer c.Close()

	switch role {
	case "run":
		// The run worker announces the manifest — every start refreshes
		// the record; the server deduplicates by content. Best effort:
		// a pipeline must run even if the announcement fails.
		go func() {
			pubCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := workerapi.PublishManifest(pubCtx, manifestJSON); err != nil {
				fmt.Fprintln(os.Stderr, "pipeline: manifest publication failed:", err)
			}
		}()
		w := worker.New(c, wire.RunQueue(runId), worker.Options{
			// Guaranteed teardown: every exit path of the run workflow
			// triggers the server's cleanup. The obs interceptor makes
			// every activity observable under its record's reference.
			Interceptors: []interceptor.WorkerInterceptor{RunInterceptor(), tracing, &obs.Interceptor{Contour: "run"}},
		})
		w.RegisterWorkflowWithOptions(definition.Workflow, workflow.RegisterOptions{Name: string(pipelineId)})
		if err := registerRecorded(w, c, rec); err != nil {
			return err
		}
		return w.Run(worker.InterruptCh())
	case "machine":
		agentId, err := id.ParseAgentId(os.Getenv(wire.EnvAgentId))
		if err != nil {
			return fmt.Errorf("%s: %w", wire.EnvAgentId, err)
		}
		// The machine's workload containers get a local OTLP intake: the
		// executor stamps the run on their telemetry and forwards it under
		// its own credential — no door address, no token in a container.
		intake, err := obs.StartReceiver(context.Background(), obs.FromEnv())
		if err != nil {
			return fmt.Errorf("otlp intake: %w", err)
		}
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = intake.Close(closeCtx)
		}()
		w := worker.New(c, wire.AgentRunQueue(agentId, runId), worker.Options{
			// Library resources (docker, k8s, ...) live their activities
			// HERE: the obs interceptor is what makes a brought kind's
			// records observable with zero code in the library.
			Interceptors: []interceptor.WorkerInterceptor{tracing, &obs.Interceptor{Contour: "machine"}},
		})
		if err := registerRecorded(w, c, rec); err != nil {
			return err
		}
		return w.Run(worker.InterruptCh())
	default:
		return fmt.Errorf("unknown role %q (%s)", role, wire.EnvRole)
	}
}

// runDescribe is what a RUN answers to the record protocol: a run is
// not an entity — it is the execution of the user's own workflow — but
// it IS a node of the ownership tree, so it speaks the same describe
// language and is read with the same verbs as everything else.
type runDescribe[P, R any] struct {
	Phase string      `json:"phase"`
	Spec  runSpec[P]  `json:"spec"`
	State runState[R] `json:"state"`
	// Labels, PendingCommands and MarkedForDeletion complete the shape
	// the door reads; a run has no queued commands of its own.
	Labels            map[string]string `json:"labels,omitempty"`
	PendingCommands   int32             `json:"pendingCommands"`
	MarkedForDeletion bool              `json:"markedForDeletion"`
}

// runSpec is what the run WAS asked to do.
type runSpec[P any] struct {
	Pipeline string `json:"pipeline"`
	Params   P      `json:"params"`
	Image    string `json:"image,omitempty"`
}

// runState is what came of it.
type runState[R any] struct {
	Result *R     `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// wrap adapts the pipeline function to a Temporal workflow: builds the
// Context, answers the record protocol, and translates resource
// failures (Ready panics) into the workflow's error.
func wrap[P, R any](pipelineId id.PipelineId, fn func(Context, P) (R, error)) func(workflow.Context, P) (R, error) {
	return func(wctx workflow.Context, params P) (result R, err error) {
		wctx = newExecutionContext(wctx)
		// The describe query answers while the run executes AND after it
		// closed — that is how `get run/x` reads a finished run through
		// the same door as every other record.
		var finished bool
		var outcome R
		var failure string
		_ = workflow.SetQueryHandler(wctx, entity.DescribeQueryName, func() (runDescribe[P, R], error) {
			out := runDescribe[P, R]{
				Phase: "running",
				Spec:  runSpec[P]{Pipeline: string(pipelineId), Params: params, Image: os.Getenv(wire.EnvImage)},
			}
			switch {
			case failure != "":
				out.Phase, out.State.Error = "failed", failure
			case finished:
				out.Phase = "completed"
				done := outcome
				out.State.Result = &done
			}
			return out, nil
		})
		defer func() {
			if p := recover(); p != nil {
				if rf, ok := p.(resourceFailure); ok {
					failure = rf.err.Error()
					err = withPartial(rf.err, result)
					return
				}
				panic(p)
			}
		}()
		// The door checked the schema before this run was allowed to start;
		// now enforce what the schema could not — the full validator tag set
		// and the type's own Validate() — so a bad submit fails here, at
		// once, instead of deep inside the run.
		if verr := checkParams(params); verr != nil {
			failure = verr.Error()
			return result, verr
		}
		result, err = fn(Context{Context: wctx, pipelineId: pipelineId}, params)
		if err != nil {
			failure = err.Error()
			return result, withPartial(err, result)
		}
		outcome, finished = result, true
		return result, err
	}
}

// record walks the pipeline function once with a recording Context: no
// workflow underneath, resources resolve to zero values, Activity calls
// register their bodies instead of executing. A panic ends the walk
// early — anything declared after it stays unregistered, so declarations
// must not sit behind code that needs live values.
func record[P, R any](pipelineId id.PipelineId, fn func(Context, P) (R, error)) (rec *recorder, err error) {
	rec = newRecorder()
	func() {
		defer func() {
			// The zero-value walk may die on user logic; that is fine —
			// everything declared up to that point is recorded.
			_ = recover()
		}()
		var zero P
		_, _ = fn(Context{pipelineId: pipelineId, rec: rec}, zero)
	}()
	if len(rec.errs) > 0 {
		return nil, errors.Join(rec.errs...)
	}
	return rec, nil
}

// registerRecorded registers the discovered activity bodies, the worker
// hooks (library workflows — entity definitions), and the builtins on a
// worker. Every role gets all of them: work runs on whichever queue its
// dispatch targets, registration is harmless everywhere else.
func registerRecorded(w worker.Worker, cl client.Client, rec *recorder) error {
	for name, fn := range rec.activities {
		w.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: name})
	}
	var errs []error
	for _, hook := range rec.workerHooks {
		errs = append(errs, hook(w, cl))
	}
	w.RegisterActivityWithOptions(uploadFileActivity, activity.RegisterOptions{Name: uploadFileActivityName})
	w.RegisterActivityWithOptions(uploadBytesActivity, activity.RegisterOptions{Name: uploadBytesActivityName})
	// The safety net for the discovery pass: an activity that was NOT
	// discovered fails loudly and immediately instead of retrying into
	// silence — the error names the fix.
	w.RegisterDynamicActivity(undiscoveredActivity, activity.DynamicRegisterOptions{})
	return errors.Join(errs...)
}

// undiscoveredActivity answers for any activity name the discovery pass
// did not see.
func undiscoveredActivity(ctx context.Context, _ converter.EncodedValues) (any, error) {
	name := activity.GetInfo(ctx).ActivityType.Name
	return nil, temporal.NewNonRetryableApplicationError(
		fmt.Sprintf("activity %q was not discovered by the registration pass: keep its declaration reachable on the optimistic zero path (no branches on live values before it)", name),
		"undiscovered-activity", nil)
}

// FailureType names the application error a failed run closes with.
const FailureType = "PipelineFailed"

// withPartial carries the run's PARTIAL result out with its error. Temporal
// keeps only the failure of a failed workflow, and a run that collected
// half its numbers before a step broke has said something worth keeping:
// the result rides in the failure's details, where the door reads it back
// as the run's state. The cause stays wrapped for errors.Is and errors.As.
func withPartial[R any](err error, result R) error {
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.HasDetails() {
		// Already carrying details of its own: not ours to overwrite.
		return err
	}
	return temporal.NewApplicationErrorWithCause(err.Error(), FailureType, err, result)
}
