package app

import (
	"context"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/notify"
)

func (s *Service) DeliverNotifications(ctx context.Context, sender notify.Sender) ([]domain.OutboxRecord, error) {
	records, err := s.repo.Outbox(ctx)
	if err != nil {
		return nil, err
	}
	var changed []domain.OutboxRecord
	now := s.clock.Now().UTC()
	for _, record := range records {
		if !record.DeliveredAt.IsZero() || record.NextAttemptAt.After(now) {
			continue
		}
		if err := sender.Send(ctx, record); err != nil {
			record = s.notify.MarkFailure(record, err)
		} else {
			record = s.notify.MarkDelivered(record)
		}
		if err := s.repo.SaveOutbox(ctx, record); err != nil {
			return changed, err
		}
		changed = append(changed, record)
	}
	return changed, nil
}
