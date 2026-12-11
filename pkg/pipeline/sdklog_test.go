package pipeline

import (
	"bytes"
	"log/slog"
	"testing"
)

// The SDK's Debug lines never reach the process log at its default
// level; what matters (warnings, errors) still does.
func TestSDKLoggerDropsDebug(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	logger := sdkLogger()
	logger.Debug("WorkflowTask scheduled", "task", 7)
	logger.Info("Worker started", "queue", "run/x")
	logger.Warn("Activity retrying", "attempt", 2)

	if bytes.Contains(out.Bytes(), []byte("WorkflowTask scheduled")) {
		t.Fatalf("a DEBUG line reached the log: %s", out.Bytes())
	}
	for _, want := range []string{"Worker started", "Activity retrying"} {
		if !bytes.Contains(out.Bytes(), []byte(want)) {
			t.Fatalf("%q missing from the log: %s", want, out.Bytes())
		}
	}
}
