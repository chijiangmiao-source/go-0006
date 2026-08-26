package publictests

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/notify"
	"seed-lot-release-lineage/internal/store"
)

type overlappingSender struct {
	blockedKey string
	entered    chan struct{}
	release    chan struct{}
	once       sync.Once
	mu         sync.Mutex
	calls      map[string]int
}

func (s *overlappingSender) Send(_ context.Context, record domain.OutboxRecord) error {
	s.mu.Lock()
	s.calls[record.IdempotencyKey]++
	call := s.calls[record.IdempotencyKey]
	s.mu.Unlock()
	if record.IdempotencyKey == s.blockedKey && call == 1 {
		s.once.Do(func() { close(s.entered) })
		<-s.release
	}
	return nil
}

func (s *overlappingSender) callCount(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[key]
}

func TestModel_ConcurrentOutboxDeliveryClaimsEachRecordOnce(t *testing.T) {
	tests := []struct {
		name string
		open func(*testing.T, context.Context) (store.Repository, func())
	}{
		{
			name: "memory repository",
			open: func(_ *testing.T, _ context.Context) (store.Repository, func()) {
				return store.NewMemory(), func() {}
			},
		},
		{
			name: "sqlite repository",
			open: func(t *testing.T, ctx context.Context) (store.Repository, func()) {
				repo, err := store.OpenSQLite(ctx, filepath.Join(t.TempDir(), "outbox.db"))
				if err != nil {
					t.Fatal(err)
				}
				return repo, func() { _ = repo.Close() }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			repo, closeRepo := tt.open(t, ctx)
			defer closeRepo()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 17, 0, 0, 0, time.UTC))
			svc, err := app.New(ctx, app.Options{Clock: clock, Repo: repo})
			if err != nil {
				t.Fatal(err)
			}
			outbox := notify.NewService(clock)
			blocked := outbox.NewRecord("batch-a", 1, "RELEASED")
			independent := outbox.NewRecord("batch-b", 1, "RELEASED")
			for _, record := range []domain.OutboxRecord{blocked, independent} {
				if err := repo.SaveOutbox(ctx, record); err != nil {
					t.Fatal(err)
				}
			}

			sender := &overlappingSender{
				blockedKey: blocked.IdempotencyKey,
				entered:    make(chan struct{}),
				release:    make(chan struct{}),
				calls:      make(map[string]int),
			}
			deliver := func() <-chan error {
				done := make(chan error, 1)
				go func() {
					_, err := svc.DeliverNotifications(ctx, sender)
					done <- err
				}()
				return done
			}

			first := deliver()
			select {
			case <-sender.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("first delivery cycle did not reach Sender")
			}
			second := deliver()
			select {
			case err := <-second:
				if err != nil {
					t.Fatalf("overlapping delivery cycle: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("overlapping delivery cycle did not skip the claimed record")
			}
			close(sender.release)
			select {
			case err := <-first:
				if err != nil {
					t.Fatalf("first delivery cycle: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("first delivery cycle did not finish")
			}

			for _, record := range []domain.OutboxRecord{blocked, independent} {
				if got := sender.callCount(record.IdempotencyKey); got != 1 {
					t.Errorf("Sender calls for %s = %d, want 1", record.IdempotencyKey, got)
				}
			}
			records, err := repo.Outbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, record := range records {
				if record.DeliveredAt.IsZero() {
					t.Errorf("outbox record %s was not marked delivered", record.IdempotencyKey)
				}
				if record.IdempotencyKey != fmt.Sprintf("%s:%06d:%s", record.BatchID, record.EventSequence, record.Notification) {
					t.Errorf("unstable idempotency key %q", record.IdempotencyKey)
				}
			}
		})
	}
}
