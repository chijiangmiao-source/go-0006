package store

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

var ErrNotFound = errors.New("not found")

type Memory struct {
	mu      sync.Mutex
	batches map[string]domain.Batch
	samples map[string]domain.Sample
	events  map[string][]domain.DomainEvent
	inbox   map[string]domain.InboxRecord
	outbox  map[string]domain.OutboxRecord
	tasks   map[string]domain.SamplingTask
	results map[string]domain.NormalizedResult
	raw     map[string]domain.InstrumentEvent
}

func NewMemory() *Memory {
	return &Memory{
		batches: map[string]domain.Batch{},
		samples: map[string]domain.Sample{},
		events:  map[string][]domain.DomainEvent{},
		inbox:   map[string]domain.InboxRecord{},
		outbox:  map[string]domain.OutboxRecord{},
		tasks:   map[string]domain.SamplingTask{},
		results: map[string]domain.NormalizedResult{},
		raw:     map[string]domain.InstrumentEvent{},
	}
}

func (m *Memory) SaveBatch(_ context.Context, batch domain.Batch) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.batches[batch.ID] = batch
	return nil
}

func (m *Memory) FindBatch(_ context.Context, id string) (domain.Batch, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	batch, ok := m.batches[id]
	return batch, ok, nil
}

func (m *Memory) SaveSample(_ context.Context, sample domain.Sample) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples[sample.Barcode] = sample
	return nil
}

func (m *Memory) FindSample(_ context.Context, barcode string) (domain.Sample, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sample, ok := m.samples[barcode]
	return sample, ok, nil
}

func (m *Memory) SamplesForBatch(_ context.Context, batchID string) ([]domain.Sample, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var samples []domain.Sample
	for _, sample := range m.samples {
		if sample.BatchID == batchID {
			samples = append(samples, sample)
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i].Barcode < samples[j].Barcode })
	return samples, nil
}

func (m *Memory) SaveSamplingTask(_ context.Context, task domain.SamplingTask) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tasks[task.ID] = task
	return nil
}

func (m *Memory) FindSamplingTask(_ context.Context, id string) (domain.SamplingTask, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	task, ok := m.tasks[id]
	return task, ok, nil
}

func (m *Memory) SamplingTasks(_ context.Context) ([]domain.SamplingTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var tasks []domain.SamplingTask
	for _, task := range m.tasks {
		tasks = append(tasks, task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].ID < tasks[j].ID })
	return tasks, nil
}

func (m *Memory) AppendDomainEvent(_ context.Context, event domain.DomainEvent) (domain.DomainEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	events := m.events[event.BatchID]
	event.Sequence = uint64(len(events) + 1)
	if len(events) > 0 {
		event.PreviousHash = events[len(events)-1].Hash
	}
	if event.ID == "" {
		event.ID = fmt.Sprintf("%s-%06d", event.BatchID, event.Sequence)
	}
	event.Hash = eventHash(event)
	m.events[event.BatchID] = append(events, event)
	return event, nil
}

func (m *Memory) EventsForBatch(_ context.Context, batchID string) ([]domain.DomainEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]domain.DomainEvent(nil), m.events[batchID]...), nil
}

func (m *Memory) VerifyEventChain(_ context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for batchID, events := range m.events {
		var previous string
		for i, event := range events {
			if event.Sequence != uint64(i+1) {
				return fmt.Errorf("batch %s event sequence gap at %d", batchID, i+1)
			}
			if event.PreviousHash != previous {
				return fmt.Errorf("batch %s event chain break at %d", batchID, i+1)
			}
			if event.Hash != eventHash(event) {
				return fmt.Errorf("batch %s event hash mismatch at %d", batchID, i+1)
			}
			previous = event.Hash
		}
	}
	return nil
}

func (m *Memory) SaveInbox(_ context.Context, record domain.InboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.inbox[record.EventID] = record
	return nil
}

func (m *Memory) DueInbox(_ context.Context, now time.Time) ([]domain.InboxRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var records []domain.InboxRecord
	for _, record := range m.inbox {
		if !record.AvailableAt.After(now) {
			records = append(records, record)
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].EventID < records[j].EventID })
	return records, nil
}

func (m *Memory) SaveOutbox(_ context.Context, record domain.OutboxRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.outbox[record.IdempotencyKey] = record
	return nil
}

func (m *Memory) Outbox(_ context.Context) ([]domain.OutboxRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var records []domain.OutboxRecord
	for _, record := range m.outbox {
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].IdempotencyKey < records[j].IdempotencyKey })
	return records, nil
}

func (m *Memory) SaveInstrumentEvent(_ context.Context, event domain.InstrumentEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raw[event.SourceEventID] = event
	return nil
}

func (m *Memory) FindInstrumentEvent(_ context.Context, sourceEventID string) (domain.InstrumentEvent, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	event, ok := m.raw[sourceEventID]
	return event, ok, nil
}

func (m *Memory) SaveNormalizedResult(_ context.Context, result domain.NormalizedResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results[result.NaturalKey] = result
	return nil
}

func (m *Memory) ResultsForBatch(_ context.Context, batchID string) ([]domain.NormalizedResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var results []domain.NormalizedResult
	for _, result := range m.results {
		if result.BatchID == batchID {
			results = append(results, result)
		}
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].AttemptNo != results[j].AttemptNo {
			return results[i].AttemptNo < results[j].AttemptNo
		}
		return results[i].NaturalKey < results[j].NaturalKey
	})
	return results, nil
}

func (m *Memory) PendingInbox(_ context.Context) ([]domain.InboxRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var records []domain.InboxRecord
	for _, record := range m.inbox {
		if record.Status == domain.InstrumentEventPendingAssociation {
			records = append(records, record)
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].EventID < records[j].EventID })
	return records, nil
}
