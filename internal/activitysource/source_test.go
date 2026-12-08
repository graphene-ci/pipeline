package activitysource

import (
	"strings"
	"testing"
)

func TestPositionValid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		p     Position
		valid bool
	}{
		{"relative file", Position{"bench/main.star", 1, 1}, true},
		{"unicode file", Position{"сценарии/main.star", 1, 1}, true},
		{"empty", Position{}, false},
		{"absolute", Position{"/tmp/main.star", 1, 1}, false},
		{"windows drive", Position{"C:/source/main.star", 1, 1}, false},
		{"backslash", Position{`bench\main.star`, 1, 1}, false},
		{"outside root", Position{"../main.star", 1, 1}, false},
		{"not normalized", Position{"bench/../main.star", 1, 1}, false},
		{"not a file", Position{".", 1, 1}, false},
		{"control character", Position{"main\n.star", 1, 1}, false},
		{"invalid utf8", Position{"main\xff.star", 1, 1}, false},
		{"too long", Position{strings.Repeat("a", 1025), 1, 1}, false},
		{"invalid line", Position{"main.star", 0, 1}, false},
		{"invalid column", Position{"main.star", 1, -1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.p.Valid(); got != tc.valid {
				t.Fatalf("Valid() = %t, want %t", got, tc.valid)
			}
		})
	}
}

func BenchmarkPositionValid(b *testing.B) {
	p := Position{"bench/main.star", 42, 1}
	for b.Loop() {
		p.Valid()
	}
}
