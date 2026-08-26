package notify

import (
	"context"
	"sync"

	"seed-lot-release-lineage/internal/domain"
)

type MemorySender struct {
	mu      sync.Mutex
	FailFor map[string]error
	Sent    []domain.OutboxRecord
}

func NewMemorySender() *MemorySender {
	return &MemorySender{FailFor: map[string]error{}}
}

func (s *MemorySender) Send(_ context.Context, record domain.OutboxRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.FailFor[record.IdempotencyKey]; err != nil {
		return err
	}
	s.Sent = append(s.Sent, record)
	return nil
}

func (s *MemorySender) DeliveredKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.Sent))
	for _, record := range s.Sent {
		keys = append(keys, record.IdempotencyKey)
	}
	return keys
}
