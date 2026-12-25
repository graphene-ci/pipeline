package wire

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A machine's labels make the trip through the environment; the system's
// own stay home, and a value nobody encoded gives none.
func TestAgentLabelsRoundTrip(t *testing.T) {
	t.Parallel()
	require.Equal(t, map[string]string{"role": "db", "tier": "a=b, \"c\""},
		ParseAgentLabels(EncodeAgentLabels(map[string]string{"role": "db", "tier": "a=b, \"c\"", LabelRun: "r-1"})))
	require.Empty(t, EncodeAgentLabels(nil))
	require.Empty(t, EncodeAgentLabels(map[string]string{LabelRun: "r-1"}))
	for _, raw := range []string{"", "role=db", "[1]", `{"role":1}`} {
		require.Empty(t, ParseAgentLabels(raw), raw)
	}
	require.Empty(t, ParseAgentLabels(`{"graphene.io/run":"forged"}`))
}
