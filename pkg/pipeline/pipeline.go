// Package pipeline is the library a pipeline author writes against. User
// code is a mix of Resource (handles with owned lifetimes in one tree),
// Activity (code executed on an execution site — see pkg/activity), and
// plain control flow; everything else — registration, containers,
// delivery — is wiring the library hides.
//
// The same user binary serves every execution site: the run worker
// (managed container or inplace process) and the per-(agent × run)
// container hosted by the agent on a machine.
package pipeline

import (
	"errors"
	"os"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/internal/activitysource"
	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// SecretRef re-export: what travels instead of a secret value.
type SecretRef = ref.SecretRef

// BlobRef re-export: what travels instead of bytes.
type BlobRef = ref.BlobRef

// Secret builds a reference into this pipeline's secret set — the values
// are assigned to the pipeline on the server. Only the name ever
// travels; the value resolves inside activities at the point of use and
// never comes back.
func Secret(_ Context, name string) SecretRef {
	return SecretRef{Name: id.SecretId(name)}
}

// UseSecret is Secret for declarations written OUTSIDE a run — trigger
// params, specs. Same reference, no Context.
func UseSecret(name string) SecretRef { return ref.Secret(name) }

// Var references an installation VARIABLE — the visible sibling of a
// secret: environment configuration (cloud folder ids, hosts) that does
// not belong in pipeline code but is not sensitive. The door replaces
// the placeholder with the variable's value when the run starts, BEFORE
// schema validation — so a declaration (a cron's params) carries no
// environment literals. Usable in any string-typed params field.
func Var(name string) string { return "${var:" + name + "}" }

// ErrUnknown reports that an at-most-once activity was dispatched but
// its outcome could not be established: it may or may not have executed.
// There is no silent retry — the caller decides by policy.
var ErrUnknown = errors.New("outcome unknown")

// serverCtx targets the server's activity queue.
func serverCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:           wire.ServerQueue,
		StartToCloseTimeout: 30 * time.Minute,
		HeartbeatTimeout:    time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
		},
	})
}

// ensureCtx bounds the ONE activity that can hang the whole run: bringing
// the (agent × run) container up. Without an overall deadline a container
// that never starts — a wrong server address, a stale runc state, a dead
// agent — retries every minute forever, and the run stays Running,
// holding every cloud resource it declared. ScheduleToCloseTimeout caps
// the total wait across retries: the container must come up within it or
// the activity fails and the run tears down instead of bleeding.
func ensureCtx(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue:              wire.ServerQueue,
		StartToCloseTimeout:    30 * time.Minute,
		ScheduleToCloseTimeout: 15 * time.Minute,
		HeartbeatTimeout:       time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    time.Minute,
		},
	})
}

// dispatchStartTimeout bounds how long a call that is not preceded by an
// ensure may wait to be started. An executor that is alive starts its
// calls at once; one that went away — the machine rebooted, its container
// was lost — leaves the call waiting, and Temporal does not retry a start
// that timed out. DispatchOnAgent does: the call never ran, so it is
// safely made again behind a fresh ensure.
const dispatchStartTimeout = time.Minute

// DispatchOnAgent runs a named activity inside the per-(agent × run)
// container, exposed as one future so independent agents converge in
// parallel. The first call of an execution on an agent brings the
// container up: an idempotent server call precedes the activity. The
// calls after it go straight to the machine, until one of them is not
// started in time: then the machine is brought up again and the call is
// made once more. Library-author surface — user code goes through
// pkg/activity.
func DispatchOnAgent(ctx Context, agentId id.AgentId, actOpts workflow.ActivityOptions, name string, args ...any) workflow.Future {
	if ctx.Recording() {
		// Callers check Recording() and register instead of dispatching;
		// a nil future here would be a caller bug.
		return nil
	}
	if actOpts.TaskQueue == "" {
		actOpts.TaskQueue = wire.AgentRunQueue(agentId, ctx.RunId())
	}
	ex := executionOf(ctx.Context)
	brought := ex != nil && ex.ensured[agentId]
	if brought && actOpts.ScheduleToStartTimeout == 0 {
		actOpts.ScheduleToStartTimeout = dispatchStartTimeout
	}
	runId := ctx.RunId()
	fut, set := workflow.NewFuture(ctx)
	workflow.Go(ctx, func(gctx workflow.Context) {
		call := func() workflow.Future {
			return workflow.ExecuteActivity(workflow.WithActivityOptions(gctx, actOpts), name, args...)
		}
		if !brought {
			if err := ensureMachine(gctx, ex, agentId, runId); err != nil {
				set.SetError(err)
				return
			}
			set.Chain(call())
			return
		}
		// The machine was brought up earlier in this execution. The call's
		// outcome is looked at before the call is handed on — a nil
		// pointer asks for the outcome alone, the value is not decoded
		// here. A start that timed out is the executor gone: the call is
		// made again behind a fresh ensure — it never ran, so nothing
		// runs twice.
		made := call()
		err := made.Get(gctx, nil)
		var timeout *temporal.TimeoutError
		switch {
		case err == nil:
			set.Chain(made)
		case !errors.As(err, &timeout) || timeout.TimeoutType() != enumspb.TIMEOUT_TYPE_SCHEDULE_TO_START:
			set.SetError(err)
		default:
			ex.ensured[agentId] = false
			if err := ensureMachine(gctx, ex, agentId, runId); err != nil {
				set.SetError(err)
				return
			}
			set.Chain(call())
		}
	})
	return fut
}

// ensureMachine brings a machine's executor up for this run and waits
// until it polls; an execution remembers the machine from then on.
func ensureMachine(ctx workflow.Context, ex *execution, agentId id.AgentId, runId id.RunId) error {
	req := wire.EnsureContainerRequest{AgentId: agentId, RunId: runId, Image: workerImage(ctx, ex)}
	if err := workflow.ExecuteActivity(ensureCtx(activitysource.WithPosition(ctx, activitysource.Position{})), wire.EnsureContainerActivity, req).Get(ctx, nil); err != nil {
		return err
	}
	if ex != nil {
		ex.ensured[agentId] = true
	}
	return nil
}

// executionKey carries a run's memory of its dispatches through every
// context derived from the root the workflow wrapper hands to the
// pipeline.
type executionKey struct{}

// execution is that memory: which machines the run brought up, and its
// own image. Workflow coroutines run one at a time, so it needs no lock.
type execution struct {
	imageRead bool
	image     string
	ensured   map[id.AgentId]bool
}

// newExecutionContext attaches the memory to the workflow's root context.
func newExecutionContext(ctx workflow.Context) workflow.Context {
	return workflow.WithValue(ctx, executionKey{}, &execution{ensured: map[id.AgentId]bool{}})
}

func executionOf(ctx workflow.Context) *execution {
	ex, _ := ctx.Value(executionKey{}).(*execution)
	return ex
}

// workerImage is the run's own image ref, for the machine's executor: an
// execution reads it through a side effect once and remembers it; without
// one it is read on every call. Recorded in history, stable across
// replays.
func workerImage(ctx workflow.Context, ex *execution) string {
	if ex == nil {
		return imageOf(ctx)
	}
	if !ex.imageRead {
		ex.imageRead = true
		ex.image = imageOf(ctx)
	}
	return ex.image
}

func imageOf(ctx workflow.Context) string {
	var image string
	if err := workflow.SideEffect(ctx, func(workflow.Context) any {
		return os.Getenv(wire.EnvImage)
	}).Get(&image); err != nil {
		return ""
	}
	return image
}
