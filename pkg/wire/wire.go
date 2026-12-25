// Package wire holds conventions shared between graphene components (the
// server, the pipeline library, and the agent): queue names and search
// attribute keys. Pure functions over identifiers — no behavior.
package wire

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/graphene-ci/pipeline/pkg/id"
	"github.com/graphene-ci/pipeline/pkg/ref"
)

// ServerQueue is the task queue of the graphene server worker: system
// entity workflows and their activities run here.
const ServerQueue = "graphene-server"

// NamespaceHeader is the request header (gRPC metadata key) naming the
// namespace a call acts in; without it the caller's own scope applies.
const NamespaceHeader = "x-graphene-namespace"

// AgentRunQueue names the task queue served by the user-code container
// hosted by the agent for one run. The container is scoped to
// (machine × run) and owned by the run: its version is the run's image
// version, and the run's end tears it down.
func AgentRunQueue(m id.AgentId, r id.RunId) string {
	return "agent/" + string(m) + "/run/" + string(r)
}

// ParseAgentRunQueue is AgentRunQueue's inverse: the machine and run a
// queue serves; ok=false for any other queue. A queue whose ids contain a
// slash is ambiguous — "agent/a/run/b/run/c" splits two ways — and is
// refused rather than attributed to a guess.
func ParseAgentRunQueue(q string) (id.AgentId, id.RunId, bool) {
	parts := strings.Split(q, "/")
	if len(parts) != 4 || parts[0] != "agent" || parts[2] != "run" || parts[1] == "" || parts[3] == "" {
		return "", "", false
	}
	return id.AgentId(parts[1]), id.RunId(parts[3]), true
}

// RunQueue names the task queue of a run's main worker (managed container
// or inplace binary): the run workflow and machine-independent activities.
func RunQueue(r id.RunId) string {
	return "run/" + string(r)
}

// Server activity names: the contract between the pipeline library and
// the server worker (the server implements these on ServerQueue).
const (
	// DeclareAgentActivity declares a machine record and waits for
	// readiness (agent connected), heartbeating while converging.
	DeclareAgentActivity = "server.agent.declare"
	// DeclareArtifactActivity declares an artifact record about stored
	// bytes and verifies them.
	DeclareArtifactActivity = "server.artifact.declare"
	// DeleteResourceActivity deletes a resource by owner reference.
	DeleteResourceActivity = "server.resource.delete"
	// AgentUserDataActivity returns the agent install script for a fresh
	// machine's user-data (the same bytes the ssh install runs).
	AgentUserDataActivity = "server.agent.user-data"
	// EnsureContainerActivity brings the per-(machine × run) container up
	// on the machine's agent: the first touch of a machine by a run pays
	// it, later touches are no-ops. Idempotent.
	EnsureContainerActivity = "server.container.ensure"
	// RunCleanupActivity is the guaranteed teardown of a finished run:
	// delete everything the run owns, stop its machine containers. The
	// run worker calls it on every exit path of the run workflow.
	RunCleanupActivity = "server.run.cleanup"

	// TransferResourceActivity moves a resource (with its subtree) under
	// a new owner. Ownership is given away, never taken: the caller must
	// be the current owner's side.
	TransferResourceActivity = "server.resource.transfer"
	// AttachAgentActivity waits for an EXISTING machine record to be
	// ready and returns its state — recognition, never creation: a
	// missing record is an error.
	AttachAgentActivity = "server.agent.attach"
	// AttachArtifactActivity is the same recognition for artifacts.
	AttachArtifactActivity = "server.artifact.attach"
	// SelectAgentsActivity lists the machine ids matching a selector
	// (record labels + capability needs) — a snapshot at call time.
	SelectAgentsActivity = "server.agents.select"
	// PublishCapabilityActivity writes a capability onto a machine's
	// record.
	PublishCapabilityActivity = "server.capability.publish"
	// ReportLeakActivity records on a machine's record that something a
	// record put on the machine outlived it: the record's removal gave
	// up. The machine is dirty until the leak is cleared.
	ReportLeakActivity = "server.leak.report"

	// StartChildRunActivity starts (or attaches to) a CHILD run owned by
	// the calling run: the server raises the child's managed container on
	// the child pipeline's own active image and stamps the child's
	// EntityOwner to the caller run — so the parent's tree, cancel cascade
	// and teardown reach it. Idempotent by child run id (USE_EXISTING):
	// a parent replay re-attaches to the live child, never forks a second.
	// The parent is taken from the activity's own workflow id, never
	// trusted from the request.
	StartChildRunActivity = "server.run.start-child"
	// AwaitChildRunActivity blocks until a child run reaches a terminal
	// state and returns its typed result as JSON (or an error for a
	// failed/cancelled child), heartbeating so a worker restart re-attaches
	// instead of re-running. The caller must own the child.
	AwaitChildRunActivity = "server.run.await-child"
)

// ReportLeakRequest says why a record's removal gave up. WHICH record and
// WHICH machine are not in it: the server takes the record from the
// calling workflow and the machine from that workflow's own task queue,
// so a caller cannot dirty a machine it does not run on.
type ReportLeakRequest struct {
	Error string `json:"error"`
}

// StartChildRunRequest asks the server to start a child run under the
// calling run. The parent (owner) is derived server-side from the
// activity's workflow id, not from this request.
type StartChildRunRequest struct {
	// RunId is the child's run id — deterministic ("<parent>-<cell>") so a
	// parent replay attaches to the same child.
	RunId string `json:"runId"`
	// Pipeline is the child's pipeline id; its ACTIVE image is used.
	Pipeline string `json:"pipeline"`
	// Params is the child pipeline's typed params, as JSON.
	Params json.RawMessage `json:"params,omitempty"`
	// Labels are user labels for the child run.
	Labels map[string]string `json:"labels,omitempty"`
}

// AwaitChildRunRequest names the child run to wait for.
type AwaitChildRunRequest struct {
	RunId string `json:"runId"`
}

// NeedSpec is one capability requirement: the capability must exist,
// be ready, and match the label constraints — equality and In only,
// k8s-selector semantics; the system never interprets values.
type NeedSpec struct {
	Name        string              `json:"name"`
	MatchLabels map[string]string   `json:"matchLabels,omitempty"`
	In          map[string][]string `json:"in,omitempty"`
}

// LabelPrefixSystem is the reserved label namespace: keys under it are
// written by the system, never by user code.
const LabelPrefixSystem = "graphene.io/"

// LabelRun marks the run that created a record — created-by, stable
// across ownership transfers (unlike EntityOwner).
const LabelRun = "graphene.io/run"

// ValidateUserLabels rejects labels a user may not set.
func ValidateUserLabels(labels map[string]string) error {
	for k := range labels {
		if strings.HasPrefix(k, LabelPrefixSystem) {
			return fmt.Errorf("label %q: the %q prefix is reserved for the system", k, LabelPrefixSystem)
		}
	}
	return nil
}

// TelemetryLabelPrefix is where an agent's own labels ride on telemetry:
// label "role" is the resource attribute "graphene.label.role" of every
// signal of that machine.
const TelemetryLabelPrefix = "graphene.label."

// UserLabels is a record's labels without the system's: what whoever
// declared it said about it.
func UserLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		if !strings.HasPrefix(k, LabelPrefixSystem) {
			out[k] = v
		}
	}
	return out
}

// EncodeAgentLabels renders an agent's labels for EnvAgentLabels: its
// user labels as one JSON object, "" when there are none.
func EncodeAgentLabels(labels map[string]string) string {
	user := UserLabels(labels)
	if len(user) == 0 {
		return ""
	}
	raw, _ := json.Marshal(user) //nolint:errchkjson // a map of strings always encodes
	return string(raw)
}

// ParseAgentLabels reads EnvAgentLabels back. A value that is not a JSON
// object of strings gives no labels: they describe the machine's
// telemetry, and a worker does not fail over a description.
func ParseAgentLabels(raw string) map[string]string {
	var labels map[string]string
	if json.Unmarshal([]byte(raw), &labels) != nil {
		return nil
	}
	return UserLabels(labels)
}

// AgentSelector picks agents by record labels and capability needs.
type AgentSelector struct {
	Labels map[string]string `json:"labels,omitempty"`
	Needs  []NeedSpec        `json:"needs,omitempty"`
}

// TransferResourceRequest asks the server to reparent a resource.
type TransferResourceRequest struct {
	Resource ref.OwnerRef `json:"resource"`
	NewOwner ref.OwnerRef `json:"newOwner"`
	// Keep bounds the stay under the new owner (stand TTL); zero keeps
	// the resource until an explicit delete.
	Keep time.Duration `json:"keep,omitempty"`
	// From names who hands the resource over (the run's workflow id
	// when the transfer comes from a run). The stand will not tear a
	// holding down from under its still-running origin.
	From string `json:"from,omitempty"`
}

// StandOwner is the owner reference of a pipeline's Stand — the
// permanent owner every pipeline has.
func StandOwner(p id.PipelineId) ref.OwnerRef {
	return ref.OwnerRef("stand/" + string(p))
}

// NamedStandOwner is the owner reference of a named stand.
func NamedStandOwner(s id.StandId) ref.OwnerRef {
	return ref.OwnerRef("stand/" + string(s))
}

// RunCleanupRequest is the run's last word: which run ended and HOW.
// The outcome is what a downstream pipeline trigger fires on — the
// cross-pipeline edge needs to know success from failure.
type RunCleanupRequest struct {
	RunId id.RunId `json:"runId"`
	// Outcome: "success" | "failure" | "canceled".
	Outcome string `json:"outcome"`
}

// EnsureContainerRequest asks the server to bring the worker container
// of (machine × run) up on the machine's agent.
type EnsureContainerRequest struct {
	AgentId id.AgentId `json:"agentId"`
	RunId   id.RunId   `json:"runId"`
	// Image is the run's own worker image: the version of the run is the
	// version of every container it touches.
	Image string `json:"image"`
}

// Environment variable names read by pipeline.Main to learn its role and
// wiring; the server and the agent set them when launching worker
// containers.
const (
	// EnvRole selects the worker role: "run" (default) or "machine".
	EnvRole = "GRAPHENE_ROLE"
	// EnvAddress is the Temporal frontend address handed to the worker.
	EnvAddress = "GRAPHENE_ADDRESS"
	// EnvRunId is the run this worker serves.
	EnvRunId = "GRAPHENE_RUN_ID"
	// EnvAgentId is set for the machine role: the machine this
	// container runs on.
	EnvAgentId = "GRAPHENE_AGENT_ID"
	// EnvAgentLabels is the labels of that machine's record, for its
	// telemetry (EncodeAgentLabels); set for the machine role.
	EnvAgentLabels = "GRAPHENE_AGENT_LABELS"
	// EnvImage is the worker's own image ref — handed to agents when the
	// run first touches a machine, so the container matches the run's
	// version.
	EnvImage = "GRAPHENE_IMAGE"
	// EnvToken is the run-scoped token; the Temporal connection goes
	// through the server's gRPC proxy, which authenticates it.
	EnvToken = "GRAPHENE_TOKEN" //nolint:gosec // the env var NAME, not a credential
	// EnvInsecure ("1"/"true") disables TLS towards the server — dev
	// contours only.
	EnvInsecure = "GRAPHENE_INSECURE"
	// EnvNamespace is the worker's namespace — symmetric to the Temporal
	// namespace it runs in; default "default".
	EnvNamespace = "GRAPHENE_NAMESPACE"
)

// Search attribute keys used across the system in addition to the ones
// registered by temporal-entity (EntityKind, EntityPhase).
var (
	// SearchAttrOwner carries the CURRENT OwnerRef of an entity — flows
	// upsert it on init and on transfer; the cascade is one visibility
	// query ("find everything owned by run/X").
	SearchAttrOwner = temporal.NewSearchAttributeKeyKeyword("EntityOwner")
	// SearchAttrKeepUntil carries the stand-TTL deadline; the server's
	// sweeper deletes what expired.
	SearchAttrKeepUntil = temporal.NewSearchAttributeKeyTime("EntityKeepUntil")
	// SearchAttrFlows mirrors the record's declared outgoing edges, one
	// keyword per flow (see EncodeFlow): the door draws a topology from a
	// listing alone — the deleted records of a finished run included,
	// whose state no worker can answer for any more.
	SearchAttrFlows = temporal.NewSearchAttributeKeyKeywordList("EntityFlows")
)

// MemoFlows is the memo field that carries a record's edges when they do
// not fit SearchAttrFlows. Nothing selects records by an edge, a listing
// only reads them — and it returns the memo with every row, a closed
// record's included.
const MemoFlows = "EntityFlows"

// MaxSearchAttributeBytes is Temporal's default limit on one search
// attribute's value, counted over its JSON. A workflow that upserts a
// larger one is not refused: the server terminates it.
const MaxSearchAttributeBytes = 2048

// flowSep separates the fields of an encoded flow. None of them may
// carry it: a ref, a protocol and a port cannot, a label is cut at it.
const flowSep = "|"

// EncodedFlow is the visibility form of one edge: `to|protocol|port|label|virtual`.
// Fields are positional so a row parses without a schema; the last two
// are "" and "" when unset, "1" marks a virtual edge.
type EncodedFlow struct {
	To       string
	Protocol string
	Port     int
	Label    string
	Virtual  bool
}

// EncodeFlow renders the edge as one search-attribute keyword.
func EncodeFlow(f EncodedFlow) string {
	port, virtual := "", ""
	if f.Port > 0 {
		port = strconv.Itoa(f.Port)
	}
	if f.Virtual {
		virtual = "1"
	}
	label, _, _ := strings.Cut(f.Label, flowSep)
	return strings.Join([]string{f.To, f.Protocol, port, label, virtual}, flowSep)
}

// DecodeFlow parses a keyword EncodeFlow produced; false for anything else.
func DecodeFlow(s string) (EncodedFlow, bool) {
	parts := strings.Split(s, flowSep)
	if len(parts) != 5 || parts[0] == "" {
		return EncodedFlow{}, false
	}
	port := 0
	if parts[2] != "" {
		n, err := strconv.Atoi(parts[2])
		if err != nil {
			return EncodedFlow{}, false
		}
		port = n
	}
	return EncodedFlow{To: parts[0], Protocol: parts[1], Port: port, Label: parts[3], Virtual: parts[4] == "1"}, true
}

// TransferOwnerCmdName is the entity command every OWNED system resource
// serves: give the resource (and so its subtree) to a new owner.
const TransferOwnerCmdName = "transfer-owner"
