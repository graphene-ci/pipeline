// Package activitysource is the private workflow-to-worker source position contract.
package activitysource

import (
	"path"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.temporal.io/sdk/workflow"
)

const Header = "graphene-activity-source-v1"

// Position identifies a source location within a pipeline revision.
// File is a clean, slash-separated path relative to the source root.
// Line and Column are one-based.
type Position struct {
	File   string `json:"file"`
	Line   int    `json:"line"`
	Column int    `json:"column"`
}

func (p Position) Valid() bool {
	return p.Line > 0 && p.Column > 0 && p.File != "" && len(p.File) <= 1024 &&
		utf8.ValidString(p.File) && !path.IsAbs(p.File) && path.Clean(p.File) == p.File &&
		p.File != "." && p.File != ".." && !strings.HasPrefix(p.File, "../") &&
		!strings.ContainsAny(p.File, `\:`) && strings.IndexFunc(p.File, unicode.IsControl) == -1
}

type key struct{}

func WithPosition(ctx workflow.Context, p Position) workflow.Context {
	return workflow.WithValue(ctx, key{}, p)
}

func FromWorkflow(ctx workflow.Context) Position {
	switch p := ctx.Value(key{}).(type) {
	case Position:
		return p
	default:
		return Position{}
	}
}
