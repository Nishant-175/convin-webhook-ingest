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

func TestIngestEventIdempotent(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 60, Payload: []byte(`{}`),
	}

	inserted, err := s.IngestEvent(ctx, evt)
	if err != nil {
		t.Fatalf("first IngestEvent: %v", err)
	}
	if !inserted {
		t.Fatal("expected first IngestEvent to return inserted=true")
	}

	// Second call with the same event_id must be a no-op.
	inserted, err = s.IngestEvent(ctx, evt)
	if err != nil {
		t.Fatalf("second IngestEvent: %v", err)
	}
	if inserted {
		t.Fatal("expected duplicate IngestEvent to return inserted=false")
	}

	// Stats should reflect exactly 1 call, not 2.
	st, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if st.CallCount != 1 || st.TotalDurationSec != 60 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=60", st)
	}
}

func TestUnprocessedRecordings(t *testing.T) {
	s := testutil.NewStore(t)
	_, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	// Insert a call with a recording URL but recording_processed=FALSE.
	evt := store.Event{
		CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10,
		RecordingURL: "https://example.com/rec.wav", Payload: []byte(`{}`),
	}
	if err := s.UpsertCall(ctx, evt); err != nil {
		t.Fatalf("UpsertCall: %v", err)
	}

	pending, err := s.UnprocessedRecordings(ctx)
	if err != nil {
		t.Fatalf("UnprocessedRecordings: %v", err)
	}

	found := false
	for _, p := range pending {
		if p.CallID == callID {
			found = true
			if p.RecordingURL != evt.RecordingURL {
				t.Fatalf("recording_url = %q, want %q", p.RecordingURL, evt.RecordingURL)
			}
		}
	}
	if !found {
		t.Fatalf("call %s not in unprocessed list", callID)
	}

	// After marking processed, the call must disappear.
	if err := s.MarkRecordingProcessed(ctx, callID); err != nil {
		t.Fatalf("MarkRecordingProcessed: %v", err)
	}
	pending, err = s.UnprocessedRecordings(ctx)
	if err != nil {
		t.Fatalf("UnprocessedRecordings: %v", err)
	}
	for _, p := range pending {
		if p.CallID == callID {
			t.Fatal("call should no longer appear after MarkRecordingProcessed")
		}
	}
}

func TestAllAccountStats(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	all, err := s.AllAccountStats(ctx)
	if err != nil {
		t.Fatalf("AllAccountStats: %v", err)
	}

	st, ok := all[accountID]
	if !ok {
		t.Fatalf("account %s not found in AllAccountStats", accountID)
	}
	if st.CallCount != 1 || st.TotalDurationSec != 30 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=30", st)
	}
}
