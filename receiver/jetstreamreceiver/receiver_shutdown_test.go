package jetstreamreceiver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.uber.org/zap"
)

// TestShutdownWithRunningWorkers shuts a single-mode receiver down while its
// workers are idle in workerLoop. Run it with -race: Shutdown must not touch
// state the workers read without synchronization.
func TestShutdownWithRunningWorkers(t *testing.T) {
	const (
		workers  = 4
		messages = 32
	)

	var handled atomic.Int32
	next, err := consumer.NewLogs(func(context.Context, plog.Logs) error {
		handled.Add(1)
		return nil
	})
	require.NoError(t, err)

	r := &jetstreamReceiver{
		logger:   zap.NewNop(),
		kind:     payloadLogs,
		cfg:      &Config{Workers: workers},
		nextLogs: next,
	}

	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	jobs := r.startWorkers(ctx)
	require.NotNil(t, jobs)
	r.started = true

	body := mustMarshalProto(t, plogotlp.NewExportRequest())
	for range messages {
		require.NoError(t, r.consumeMessage(ctx, jobs, encodedOTLPMessage(t, body, "application/x-protobuf", "", false)))
	}
	// Every worker has handled messages and gone back to waiting for the
	// next job when Shutdown runs.
	require.Eventually(t, func() bool { return handled.Load() == messages }, 5*time.Second, time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- r.Shutdown(context.Background()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "Shutdown did not return: workers were not stopped")
	}
	require.False(t, r.started)
}
