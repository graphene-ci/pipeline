package pipeline

import (
	"log/slog"

	temporallog "go.temporal.io/sdk/log"
)

// sdkLogger is the Temporal SDK's logger in a pipeline binary. Left
// unset, the SDK logs every task and timer at DEBUG to stderr: a dozen
// lines a minute per worker that say nothing a run's own telemetry does
// not. The SDK speaks through the process logger, so its level is the
// process's — INFO by default.
func sdkLogger() temporallog.Logger {
	return temporallog.NewStructuredLogger(slog.Default())
}
