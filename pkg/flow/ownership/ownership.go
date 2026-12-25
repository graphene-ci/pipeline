// Package ownership is the tree mechanics every owned system resource
// shares: the CURRENT owner lives in entity State (ownership is given
// away, never taken — mutable by one command), and is mirrored into the
// EntityOwner search attribute so the cascade is one visibility query.
// A transfer may bound the stay under the new owner (stand TTL) — the
// deadline mirrors into EntityKeepUntil for the server's sweeper.
package ownership

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/graphene-ci/temporal-entity/pkg/entdefine"
	entity "github.com/graphene-ci/temporal-entity/pkg/entity"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/graphene-ci/pipeline/pkg/ref"
	"github.com/graphene-ci/pipeline/pkg/wire"
)

// State is the owned half of a resource's entity state — embed it.
type State struct {
	// Owner is the CURRENT owner ("kind/id").
	Owner ref.OwnerRef `json:"owner,omitempty"`
	// KeepUntil bounds the stay under the current owner; nil means
	// until an explicit delete.
	KeepUntil *time.Time `json:"keepUntil,omitempty"`
	// Flows are the OUTGOING data-flow edges this record declares — the
	// second axis, orthogonal to ownership: who it talks to and how.
	// A UI draws the topology from them (Р-Н25). Declared intent, not
	// verified traffic. Empty on records that talk to nothing.
	Flows []Flow `json:"flows,omitempty"`
}

// Protocol is HOW an edge talks. It is an OPEN vocabulary: the
// constants below are the known ones a UI renders and a query groups
// by, but the type is a string alias, so a user names their own with
// Protocol("mqtt") — the set is not sealed.
type Protocol string

// The known edge protocols (a user may still use any other).
const (
	TCP            Protocol = "tcp"
	HTTP           Protocol = "http"
	GRPC           Protocol = "grpc"
	PrometheusPull Protocol = "prometheus_pull"
	RemoteWrite    Protocol = "remote_write"
	OTLP           Protocol = "otlp"
	// The agent↔server virtual protocols — always present on an agent.
	Command Protocol = "command"
	TTY     Protocol = "tty"
)

// Flow is one declared outgoing edge: this record initiates a
// connection TO another, over a protocol, carrying something.
type Flow struct {
	// To is the target — a record ref ("agent/edge-1") or an external
	// endpoint ("graphene-server", "10.0.0.5").
	To string `json:"to"`
	// Protocol names HOW.
	Protocol Protocol `json:"protocol"`
	// Label is the human note on the edge ("logs", "node metrics").
	Label string `json:"label,omitempty"`
	// Port is the target port, kept SEPARATE from the label so a UI can
	// show it distinctly; 0 when the protocol needs none.
	Port int `json:"port,omitempty"`
	// Virtual marks a system edge that always exists (agent↔server obs/
	// command/tty), not one the user declared.
	Virtual bool `json:"virtual,omitempty"`
}

// TransferCmd gives the resource to a new owner.
type TransferCmd struct {
	NewOwner ref.OwnerRef  `json:"newOwner"`
	Keep     time.Duration `json:"keep,omitempty"`
}

// Name is the command's wire identity — one for every owned kind.
func (TransferCmd) Name() entity.CommandName {
	return entity.CommandName(wire.TransferOwnerCmdName)
}

// Result binds the response type.
func (TransferCmd) Result() TransferRes { return TransferRes{} }

// Validate rejects a malformed owner before anything runs.
func (c TransferCmd) Validate() error {
	if err := c.NewOwner.Validate(); err != nil {
		return err
	}
	if c.Keep < 0 {
		return fmt.Errorf("keep must not be negative")
	}
	return nil
}

// TransferRes reports the resulting owner.
type TransferRes struct {
	Owner ref.OwnerRef `json:"owner"`
}

// Init sets the initial owner at entity init and mirrors it into the
// search attributes.
func Init(ctx workflow.Context, st *State, owner ref.OwnerRef) {
	st.Owner = owner
	upsert(ctx, st)
}

// Register wires the transfer command into a definition; get locates the
// owned half inside the flow's own State.
func Register[Spec, S any](def *entdefine.Definition[Spec, S], get func(*S) *State) {
	entdefine.Handle(def, func(ctx workflow.Context, ec *entdefine.Ctx[Spec, S], cmd TransferCmd) (TransferRes, error) {
		st := get(ec.State())
		st.Owner = cmd.NewOwner
		if cmd.Keep > 0 {
			deadline := workflow.Now(ctx).Add(cmd.Keep)
			st.KeepUntil = &deadline
		} else {
			st.KeepUntil = nil
		}
		upsert(ctx, st)
		return TransferRes{Owner: st.Owner}, nil
	})
}

// Mirror writes the ownership state into the record's search attributes
// — owner, keep-until and the declared flows. Init and the transfer
// command call it; a kind that fills Flows after Init calls it itself,
// or the listing shows the record without its edges.
func Mirror(ctx workflow.Context, st *State) { upsert(ctx, st) }

// MirrorFlows renders the flows as the keywords visibility indexes.
func MirrorFlows(flows []Flow) []string {
	out := make([]string, 0, len(flows))
	for _, f := range flows {
		out = append(out, wire.EncodeFlow(wire.EncodedFlow{
			To: f.To, Protocol: string(f.Protocol), Port: f.Port, Label: f.Label, Virtual: f.Virtual,
		}))
	}
	return out
}

// FlowsFromMirror parses the keywords back into flows; a keyword that is
// not one is skipped.
func FlowsFromMirror(keywords []string) []Flow {
	out := make([]Flow, 0, len(keywords))
	for _, k := range keywords {
		e, ok := wire.DecodeFlow(k)
		if !ok {
			continue
		}
		out = append(out, Flow{To: e.To, Protocol: Protocol(e.Protocol), Port: e.Port, Label: e.Label, Virtual: e.Virtual})
	}
	return out
}

func upsert(ctx workflow.Context, st *State) {
	attrs := []temporal.SearchAttributeUpdate{
		wire.SearchAttrOwner.ValueSet(string(st.Owner)),
	}
	if st.KeepUntil != nil {
		attrs = append(attrs, wire.SearchAttrKeepUntil.ValueSet(*st.KeepUntil))
	} else {
		attrs = append(attrs, wire.SearchAttrKeepUntil.ValueUnset())
	}
	// The edges ride along: a topology is drawn from a listing, and the
	// deleted records of a finished run have no other way to tell theirs.
	// They grow with the record's peers and the attribute has a hard
	// limit, so a list past it rides in the memo instead. A list that fits
	// stays where it was: histories of records already running replay, and
	// none of them holds a longer one — Temporal ended those at birth.
	keywords := MirrorFlows(st.Flows)
	fits := flowsFit(keywords)
	if len(keywords) > 0 && fits {
		attrs = append(attrs, wire.SearchAttrFlows.ValueSet(keywords))
	} else {
		attrs = append(attrs, wire.SearchAttrFlows.ValueUnset())
	}
	// Visibility is a mirror, not the record: an installation without
	// the custom attributes still works, only listing degrades.
	_ = workflow.UpsertTypedSearchAttributes(ctx, attrs...)
	if !fits {
		_ = workflow.UpsertMemo(ctx, map[string]any{wire.MemoFlows: keywords})
	}
}

// flowsFit says whether the keywords fit one search attribute, counted as
// Temporal counts: the JSON of the list.
func flowsFit(keywords []string) bool {
	raw, err := json.Marshal(keywords)
	return err == nil && len(raw) <= wire.MaxSearchAttributeBytes
}

// ListedFlows reads a record's edges off its row in a listing: the search
// attribute, or the memo when they did not fit it.
func ListedFlows(row *workflowpb.WorkflowExecutionInfo) []Flow {
	for _, payload := range []*commonpb.Payload{
		row.GetSearchAttributes().GetIndexedFields()[wire.SearchAttrFlows.GetName()],
		row.GetMemo().GetFields()[wire.MemoFlows],
	} {
		var keywords []string
		if payload != nil && converter.GetDefaultDataConverter().FromPayload(payload, &keywords) == nil && len(keywords) > 0 {
			return FlowsFromMirror(keywords)
		}
	}
	return nil
}
