package ingest

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/config"
	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

func TestRecordingProcessingErrorsAreLogged(t *testing.T) {
	cfg := config.Load()
	st, err := store.New(context.Background(), cfg.PostgresDSN, cfg.DBMaxConns)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	defer st.Close()
	callID := "call_recording_error_logging"
	accountID := "acc_recording_error_logging"
	t.Cleanup(func() {
		_, _ = st.Pool().Exec(context.Background(),
			`DELETE FROM calls WHERE call_id = $1`, callID)
		_, _ = st.Pool().Exec(context.Background(),
			`DELETE FROM account_stats WHERE account_id = $1`, accountID)
	})
	var logs bytes.Buffer
	svc := New(st, stats.NewCache(), nil, slog.New(slog.NewTextHandler(&logs, nil)))

	svc.enqueueRecording(store.Event{CallID: callID, RecordingURL: "https://example.com/missing.wav"})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := svc.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	message := logs.String()
	if !strings.Contains(message, "recording processing failed") || !strings.Contains(message, callID) {
		t.Fatalf("logs = %q, want recording failure and call ID", message)
	}
}
