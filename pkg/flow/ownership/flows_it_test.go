package ownership

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/pkg/wire"
)

// peered is a record with flows: it continues as new once, as every
// long-lived record does, and ends when told to.
func peered(ctx workflow.Context, flows []Flow, again bool) error {
	st := State{Flows: flows}
	if !again {
		Init(ctx, &st, "run/r")
	}
	if !again {
		return workflow.NewContinueAsNewError(ctx, peered, flows, true)
	}
	workflow.GetSignalChannel(ctx, "end").Receive(ctx, nil)
	return nil
}

// flowsOfSize are flows whose mirror is exactly size bytes of JSON.
func flowsOfSize(t *testing.T, size int) []Flow {
	t.Helper()
	var flows []Flow
	bytes := func() int {
		raw, err := json.Marshal(MirrorFlows(flows))
		require.NoError(t, err)
		return len(raw)
	}
	for bytes() < size-120 {
		flows = append(flows, Flow{To: fmt.Sprintf("docker/run-storage-%d-ydb", len(flows)), Protocol: TCP, Port: 19001, Label: "interconnect"})
	}
	flows = append(flows, Flow{To: "x", Protocol: TCP})
	for bytes() < size {
		flows[len(flows)-1].To += "x"
	}
	require.Equal(t, size, bytes())
	return flows
}

// Against a real server, opt-in (GRAPHENE_TEMPORAL_IT=1, TEMPORAL_CLI): a
// record of any number of peers comes to be, and its row in a listing
// carries every edge — while it lives, across continue-as-new, and after
// it is over. The size at the limit is the server's own count: one byte
// more in the attribute and the server ends the record.
func TestARecordOfManyPeersLivesAndListsItsFlows(t *testing.T) {
	if ok, err := strconv.ParseBool(os.Getenv("GRAPHENE_TEMPORAL_IT")); err != nil || !ok {
		t.Skip("set GRAPHENE_TEMPORAL_IT=1 and TEMPORAL_CLI to run against a dev server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	srv, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: os.Getenv("TEMPORAL_CLI"), ClientOptions: &client.Options{}, LogLevel: "error",
		SearchAttributes: temporal.NewSearchAttributes(
			wire.SearchAttrOwner.ValueSet("seed"), wire.SearchAttrKeepUntil.ValueSet(time.Now()), wire.SearchAttrFlows.ValueSet([]string{"seed"})),
	})
	require.NoError(t, err)
	defer func() { _ = srv.Stop() }()
	c := srv.Client()
	w := worker.New(c, "q", worker.Options{})
	w.RegisterWorkflow(peered)
	require.NoError(t, w.Start())
	defer w.Stop()

	row := func(id string, status enums.WorkflowExecutionStatus) *workflowpb.WorkflowExecutionInfo {
		t.Helper()
		var got *workflowpb.WorkflowExecutionInfo
		require.Eventually(t, func() bool {
			list, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{Query: "WorkflowId = '" + id + "'"})
			if err != nil {
				return false
			}
			for _, e := range list.GetExecutions() {
				// The row of a run that has not mirrored yet is not it.
				if e.GetStatus() == status && len(ListedFlows(e)) > 0 {
					got = e
					return true
				}
			}
			return false
		}, 20*time.Second, 100*time.Millisecond, "%s never was %s", id, status)
		return got
	}
	for _, size := range []int{500, wire.MaxSearchAttributeBytes, wire.MaxSearchAttributeBytes + 1, 100_000} {
		id := "docker/" + strconv.Itoa(size)
		flows := flowsOfSize(t, size)
		_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "q"}, peered, flows, false)
		require.NoError(t, err)
		require.Equal(t, flows, ListedFlows(row(id, enums.WORKFLOW_EXECUTION_STATUS_RUNNING)), "%d bytes, alive after continue-as-new", size)
		require.NoError(t, c.SignalWorkflow(ctx, id, "", "end", nil))
		require.Equal(t, flows, ListedFlows(row(id, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED)), "%d bytes, over", size)
	}
}
