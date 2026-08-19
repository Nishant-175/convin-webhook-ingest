// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger
	wg    sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Close waits for all in-flight recording goroutines to finish.
// Call this after the HTTP server has stopped accepting new requests
// and before closing the database pool.
func (s *Service) Close() {
	s.wg.Wait()
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// RecoverUnprocessed queries for calls whose recording was never processed
// (e.g. because the previous process was killed mid-flight) and kicks off
// asynchronous processing for each.  Call this once at startup, after the
// database is available but before the HTTP server begins accepting traffic.
func (s *Service) RecoverUnprocessed(ctx context.Context) error {
	pending, err := s.store.UnprocessedRecordings(ctx)
	if err != nil {
		return err
	}
	for _, c := range pending {
		s.log.Info("recovering unprocessed recording",
			"call_id", c.CallID,
			"recording_url", c.RecordingURL)
		rec := store.Event{CallID: c.CallID, RecordingURL: c.RecordingURL}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.processRecording(context.Background(), rec); err != nil {
				s.log.Error("processRecording recovery failed",
					"call_id", rec.CallID,
					"recording_url", rec.RecordingURL,
					"err", err)
			}
		}()
	}
	if len(pending) > 0 {
		s.log.Info("startup recovery launched", "count", len(pending))
	}
	return nil
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}

	inserted, err := s.store.IngestEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	// Use context.Background so the goroutine is not cancelled when the HTTP
	// response is written.  The WaitGroup ensures graceful shutdown drains
	// in-flight recording work before the database pool is closed.
	if rec.RecordingURL != "" {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.processRecording(context.Background(), rec); err != nil {
				s.log.Error("processRecording failed",
					"call_id", rec.CallID,
					"recording_url", rec.RecordingURL,
					"err", err)
			}
		}()
	}

	return nil
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
