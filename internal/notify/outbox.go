package notify

import (
	"context"
	"fmt"

	"seed-lot-release-lineage/internal/domain"
)

type Sender interface {
	Send(context.Context, domain.OutboxRecord) error
}

type Service struct {
	clock domain.Clock
}

func NewService(clock domain.Clock) *Service {
	return &Service{clock: clock}
}

func (s *Service) NewRecord(batchID string, sequence uint64, notification string) domain.OutboxRecord {
	key := fmt.Sprintf("%s:%06d:%s", batchID, sequence, notification)
	return domain.OutboxRecord{
		ID:             key,
		BatchID:        batchID,
		EventSequence:  sequence,
		Notification:   notification,
		IdempotencyKey: key,
		NextAttemptAt:  s.clock.Now().UTC(),
	}
}

func (s *Service) MarkFailure(record domain.OutboxRecord, err error) domain.OutboxRecord {
	record.AttemptCount++
	record.LastError = err.Error()
	delay := Backoff(record.AttemptCount)
	record.NextAttemptAt = s.clock.Now().UTC().Add(delay)
	return record
}

func (s *Service) MarkDelivered(record domain.OutboxRecord) domain.OutboxRecord {
	record.DeliveredAt = s.clock.Now().UTC()
	record.LastError = ""
	return record
}
