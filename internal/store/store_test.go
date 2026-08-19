package store_test

import (
	"context"
	"testing"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

func TestInsertEventThenExists(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	}

	exists, err := s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if exists {
		t.Fatal("expected event to be absent before insert")
	}

	if err := s.InsertEvent(ctx, evt); err != nil {
		t.Fatalf("InsertEvent: %v", err)
	}

	exists, err = s.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected event to exist after insert")
	}
}

func TestIngestIsIdempotent(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()
	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{"event_id":"` + eventID + `"}`),
	}

	first, err := s.Ingest(ctx, evt)
	if err != nil {
		t.Fatalf("first Ingest: %v", err)
	}
	second, err := s.Ingest(ctx, evt)
	if err != nil {
		t.Fatalf("second Ingest: %v", err)
	}
	if !first || second {
		t.Fatalf("inserted results = %v, %v; want true, false", first, second)
	}

	got, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 10 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=10", got)
	}
}

func TestIngestRollsBackWhenStatsUpdateFails(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	_, err := s.Pool().Exec(ctx, `
		CREATE OR REPLACE FUNCTION reject_test_stats_update() RETURNS trigger AS $$
		BEGIN
			RAISE EXCEPTION 'forced stats failure';
		END;
		$$ LANGUAGE plpgsql`)
	if err != nil {
		t.Fatalf("create trigger function: %v", err)
	}
	_, err = s.Pool().Exec(ctx, `
		CREATE TRIGGER reject_test_stats_update
		BEFORE INSERT OR UPDATE ON account_stats
		FOR EACH ROW EXECUTE FUNCTION reject_test_stats_update()`)
	if err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	t.Cleanup(func() {
		_, _ = s.Pool().Exec(context.Background(), `DROP TRIGGER IF EXISTS reject_test_stats_update ON account_stats`)
		_, _ = s.Pool().Exec(context.Background(), `DROP FUNCTION IF EXISTS reject_test_stats_update()`)
	})

	inserted, err := s.Ingest(ctx, store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	})
	if err == nil || inserted {
		t.Fatalf("Ingest result = %v, %v; want false and an error", inserted, err)
	}

	var eventCount, callCount int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID).Scan(&eventCount); err != nil {
		t.Fatalf("event count: %v", err)
	}
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM calls WHERE call_id = $1`, callID).Scan(&callCount); err != nil {
		t.Fatalf("call count: %v", err)
	}
	if eventCount != 0 || callCount != 0 {
		t.Fatalf("stored event/call counts = %d/%d, want 0/0", eventCount, callCount)
	}
}

func TestIncrementAccountStatsAccumulates(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}
	if err := s.IncrementAccountStats(ctx, accountID, 12); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	got, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("got %+v, want CallCount=2 TotalDurationSec=42", got)
	}
}

func TestUpsertCallThenMarkRecordingProcessed(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10,
		RecordingURL: "https://example.com/a.wav", Payload: []byte(`{}`),
	}
	if err := s.UpsertCall(ctx, evt); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}
	if err := s.MarkRecordingProcessed(ctx, callID); err != nil {
		t.Fatalf("MarkRecordingProcessed: %v", err)
	}

	var processed bool
	row := s.Pool().QueryRow(ctx, `SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("expected recording_processed to be true")
	}
}
