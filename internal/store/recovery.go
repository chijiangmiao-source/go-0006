package store

import (
	"context"
	"fmt"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

type RecoveryReport struct {
	EventChainOK       bool
	RecoveredTasks     []string
	PendingInboxEvents []string
	OutboxDue          []string
}

func Recover(ctx context.Context, repo Repository, now time.Time) (RecoveryReport, error) {
	report := RecoveryReport{EventChainOK: true}
	if err := repo.VerifyEventChain(ctx); err != nil {
		report.EventChainOK = false
		return report, err
	}
	tasks, err := repo.SamplingTasks(ctx)
	if err != nil {
		return report, fmt.Errorf("load sampling tasks: %w", err)
	}
	for _, task := range tasks {
		if task.Status == domain.SamplingTaskClaimed && !task.LeaseUntil.After(now.UTC()) {
			task.Status = domain.SamplingTaskOpen
			task.LeaseHolder = ""
			task.LeaseUntil = time.Time{}
			task.Revision++
			if err := repo.SaveSamplingTask(ctx, task); err != nil {
				return report, fmt.Errorf("recover sampling task %s: %w", task.ID, err)
			}
			report.RecoveredTasks = append(report.RecoveredTasks, task.ID)
		}
	}
	inbox, err := repo.PendingInbox(ctx)
	if err != nil {
		return report, fmt.Errorf("load pending inbox: %w", err)
	}
	for _, record := range inbox {
		report.PendingInboxEvents = append(report.PendingInboxEvents, record.EventID)
	}
	outbox, err := repo.Outbox(ctx)
	if err != nil {
		return report, fmt.Errorf("load outbox: %w", err)
	}
	for _, record := range outbox {
		if record.DeliveredAt.IsZero() && !record.NextAttemptAt.After(now.UTC()) {
			report.OutboxDue = append(report.OutboxDue, record.IdempotencyKey)
		}
	}
	return report, nil
}
