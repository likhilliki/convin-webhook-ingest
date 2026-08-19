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
	store        *store.Store
	cache        *stats.Cache
	rdb          *redis.Client
	log          *slog.Logger
	recordingCtx context.Context
	recordingWG  sync.WaitGroup
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log, recordingCtx: context.Background()}
}

// Start rebuilds volatile state and resumes recordings left by an earlier run.
func (s *Service) Start(ctx context.Context) error {
	durable, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	cacheStats := make(map[string]stats.AccountStats, len(durable))
	for accountID, value := range durable {
		cacheStats[accountID] = stats.AccountStats{
			CallCount: value.CallCount, TotalDurationSec: value.TotalDurationSec,
		}
	}
	s.cache.Load(cacheStats)

	pending, err := s.store.PendingRecordings(ctx)
	if err != nil {
		return err
	}
	for _, recording := range pending {
		s.enqueueRecording(store.Event{CallID: recording.CallID, RecordingURL: recording.RecordingURL})
	}
	return nil
}

// Shutdown waits for recording work to finish before dependencies close.
func (s *Service) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.recordingWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// StatsFromStore reads durable totals on a cache miss and fills the cache.
func (s *Service) StatsFromStore(ctx context.Context, accountID string) (stats.AccountStats, error) {
	if value, ok := s.cache.Lookup(accountID); ok {
		return value, nil
	}

	durable, err := s.store.AccountStats(ctx, accountID)
	if err != nil {
		return stats.AccountStats{}, err
	}
	value := stats.AccountStats{
		CallCount:        durable.CallCount,
		TotalDurationSec: durable.TotalDurationSec,
	}
	s.cache.SetIfAbsent(accountID, value)
	return value, nil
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
	inserted, err := s.store.Ingest(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.enqueueRecording(rec)
	}

	return nil
}

func (s *Service) enqueueRecording(rec store.Event) {
	s.recordingWG.Add(1)
	go func() {
		defer s.recordingWG.Done()
		if err := s.processRecording(s.recordingCtx, rec); err != nil {
			s.log.Error("recording processing failed", "call_id", rec.CallID, "err", err)
		}
	}()
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	timer := time.NewTimer(recordingWork)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
