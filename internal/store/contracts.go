package store

import (
	"context"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

type Repository interface {
	SaveBatch(context.Context, domain.Batch) error
	FindBatch(context.Context, string) (domain.Batch, bool, error)
	SaveSample(context.Context, domain.Sample) error
	FindSample(context.Context, string) (domain.Sample, bool, error)
	SamplesForBatch(context.Context, string) ([]domain.Sample, error)
	SaveSamplingTask(context.Context, domain.SamplingTask) error
	FindSamplingTask(context.Context, string) (domain.SamplingTask, bool, error)
	SamplingTasks(context.Context) ([]domain.SamplingTask, error)
	SaveInstrumentEvent(context.Context, domain.InstrumentEvent) error
	FindInstrumentEvent(context.Context, string) (domain.InstrumentEvent, bool, error)
	SaveNormalizedResult(context.Context, domain.NormalizedResult) error
	ResultsForBatch(context.Context, string) ([]domain.NormalizedResult, error)
	AppendDomainEvent(context.Context, domain.DomainEvent) (domain.DomainEvent, error)
	EventsForBatch(context.Context, string) ([]domain.DomainEvent, error)
	VerifyEventChain(context.Context) error
	SaveInbox(context.Context, domain.InboxRecord) error
	DueInbox(context.Context, time.Time) ([]domain.InboxRecord, error)
	PendingInbox(context.Context) ([]domain.InboxRecord, error)
	SaveOutbox(context.Context, domain.OutboxRecord) error
	Outbox(context.Context) ([]domain.OutboxRecord, error)
}

var _ Repository = (*Memory)(nil)
