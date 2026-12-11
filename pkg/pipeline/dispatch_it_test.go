package pipeline

import (
	"context"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/pkg/wire"
)

// machineCalls runs calls on a machine through the root a pipeline really
// gets from its workflow wrapper, and stops for a signal halfway: that
// is where a test takes the machine's executor away.
func machineCalls(ctx workflow.Context, calls int) error {
	pctx := Context{Context: newExecutionContext(ctx), pipelineId: "bench"}
	opts := workflow.ActivityOptions{
		StartToCloseTimeout:    time.Minute,
		ScheduleToStartTimeout: 3 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 30},
	}
	for i := range calls {
		if i == calls/2 {
			workflow.GetSignalChannel(ctx, "go").Receive(ctx, nil)
		}
		if err := DispatchOnAgent(pctx, "m1", opts, "work", "x").Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}

// dispatchServer is a dev server with the two queues a machine call
// touches: the server's ensure, and the machine — whose executor a test
// takes away, and whose ensure brings it back, as the agent's would.
type dispatchServer struct {
	srv     *testsuite.DevServer
	machine worker.Worker
	up      bool
	ensures int
	works   int
	mu      sync.Mutex
}

func startDispatchServer(t *testing.T, ctx context.Context) *dispatchServer {
	t.Helper()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Stop() })
	d := &dispatchServer{srv: srv}
	// The workflow and the ensure live on the server's queue and never
	// go away; the machine's worker is the one a test takes and brings back.
	server := worker.New(srv.Client(), wire.ServerQueue, worker.Options{})
	server.RegisterWorkflow(machineCalls)
	server.RegisterActivityWithOptions(d.ensure, activity.RegisterOptions{Name: wire.EnsureContainerActivity})
	require.NoError(t, server.Start())
	t.Cleanup(server.Stop)
	t.Cleanup(func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.machine != nil {
			d.machine.Stop()
		}
	})
	require.NoError(t, d.startMachine())
	return d
}

// startMachine is the agent starting the run's executor on the machine.
func (d *dispatchServer) startMachine() error {
	w := worker.New(d.srv.Client(), wire.AgentRunQueue("m1", "bench"), worker.Options{})
	w.RegisterActivityWithOptions(d.work, activity.RegisterOptions{Name: "work"})
	if err := w.Start(); err != nil {
		return err
	}
	d.mu.Lock()
	d.machine, d.up = w, true
	d.mu.Unlock()
	return nil
}

func (d *dispatchServer) stopMachine() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.machine.Stop()
	d.up = false
}

// ensure is the server's call as an agent sees it: the machine's
// executor is up again when it answers.
func (d *dispatchServer) ensure(context.Context, wire.EnsureContainerRequest) error {
	d.mu.Lock()
	d.ensures++
	up := d.up
	d.mu.Unlock()
	if up {
		return nil
	}
	return d.startMachine()
}

func (d *dispatchServer) work(context.Context, string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.works++
	return nil
}

func devServerContext(t *testing.T) context.Context {
	t.Helper()
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	t.Setenv(wire.EnvImage, "worker:test")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// Against a real dev server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI):
// a machine is brought up once per execution, however many calls follow,
// and a call costs about half the history it did when every call was
// preceded by an ensure and read its image through a side effect.
func TestDispatchEnsuresAMachineOnce(t *testing.T) {
	ctx := devServerContext(t)
	d := startDispatchServer(t, ctx)
	handle, err := d.srv.Client().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/bench", TaskQueue: wire.ServerQueue}, machineCalls, 20)
	require.NoError(t, err)
	require.NoError(t, signalWhen(ctx, t, d, handle, 10))
	require.NoError(t, handle.Get(ctx, nil))
	d.stopMachine()
	info, err := d.srv.Client().DescribeWorkflowExecution(ctx, "run/bench", "")
	require.NoError(t, err)
	t.Logf("MEASURE 20 machine calls on 1 machine: %d ensure activities, %d history events, %d history bytes",
		d.ensures, info.GetWorkflowExecutionInfo().GetHistoryLength(), info.GetWorkflowExecutionInfo().GetHistorySizeBytes())
	require.Equal(t, 20, d.works)
	require.Equal(t, 1, d.ensures, "ensure activities")
}

// A machine's executor goes away between two calls. The call after it is
// not preceded by an ensure, and Temporal does not retry a start that
// timed out: the call is made again behind a fresh ensure, and runs once
// — instead of hanging on a queue nobody polls, or failing the run.
func TestDispatchOutlivesALostExecutor(t *testing.T) {
	ctx := devServerContext(t)
	d := startDispatchServer(t, ctx)
	handle, err := d.srv.Client().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "run/bench", TaskQueue: wire.ServerQueue}, machineCalls, 4)
	require.NoError(t, err)
	// Two calls ran on the machine; then the machine is gone, and the
	// workflow is let go.
	require.NoError(t, d.stopMachineAndSignal(ctx, t, handle, 2))
	require.NoError(t, handle.Get(ctx, nil))
	d.mu.Lock()
	defer d.mu.Unlock()
	require.Equal(t, 4, d.works, "every call ran exactly once")
	require.Equal(t, 2, d.ensures, "the machine was brought up again for the call that found it gone")
}

// awaitCalls blocks until the machine has run that many calls.
func (d *dispatchServer) awaitCalls(ctx context.Context, t *testing.T, works int) {
	t.Helper()
	for {
		d.mu.Lock()
		ran := d.works
		d.mu.Unlock()
		if ran >= works {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func signalGo(ctx context.Context, t *testing.T, d *dispatchServer, handle client.WorkflowRun) {
	t.Helper()
	require.NoError(t, d.srv.Client().SignalWorkflow(ctx, "run/bench", handle.GetRunID(), "go", nil))
}

// signalWhen lets the workflow past its halfway signal once the machine
// has run that many calls.
func signalWhen(ctx context.Context, t *testing.T, d *dispatchServer, handle client.WorkflowRun, works int) error {
	t.Helper()
	d.awaitCalls(ctx, t, works)
	signalGo(ctx, t, d, handle)
	return nil
}

// stopMachineAndSignal does that with the machine's executor taken away
// first: what follows runs against a queue nobody polls.
func (d *dispatchServer) stopMachineAndSignal(ctx context.Context, t *testing.T, handle client.WorkflowRun, works int) error {
	t.Helper()
	d.awaitCalls(ctx, t, works)
	d.stopMachine()
	signalGo(ctx, t, d, handle)
	return nil
}
