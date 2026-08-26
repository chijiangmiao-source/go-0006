package sampling

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

var (
	ErrTaskNotFound        = errors.New("sampling task not found")
	ErrLeaseConflict       = errors.New("sampling task lease conflict")
	ErrCompletionConflict  = errors.New("sampling completion idempotency conflict")
	ErrTaskAlreadyComplete = errors.New("sampling task already completed")
)

type Queue struct {
	mu      sync.Mutex
	clock   domain.Clock
	tasks   map[string]domain.SamplingTask
	samples map[string]domain.Sample
}

func NewQueue(clock domain.Clock) *Queue {
	return &Queue{
		clock:   clock,
		tasks:   map[string]domain.SamplingTask{},
		samples: map[string]domain.Sample{},
	}
}

func (q *Queue) CreateInitialTask(batch domain.Batch, rootBarcode string) domain.SamplingTask {
	q.mu.Lock()
	defer q.mu.Unlock()
	root := domain.Sample{
		Barcode:   rootBarcode,
		BatchID:   batch.ID,
		Purpose:   domain.SampleRoot,
		AttemptNo: 1,
		Valid:     true,
	}
	task := domain.SamplingTask{
		ID:             batch.InitialSamplingTask,
		BatchID:        batch.ID,
		ParentBarcode:  rootBarcode,
		TargetPurposes: []domain.SamplePurpose{domain.SamplePrimary, domain.SampleWorking, domain.SampleParallel, domain.SampleRetain},
		Status:         domain.SamplingTaskOpen,
	}
	q.samples[rootBarcode] = root
	q.tasks[task.ID] = task
	return task
}

func (q *Queue) Claim(_ context.Context, taskID, holder string, leaseFor time.Duration) (domain.SamplingTask, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	task, ok := q.tasks[taskID]
	if !ok {
		return domain.SamplingTask{}, ErrTaskNotFound
	}
	now := q.clock.Now().UTC()
	if task.Status == domain.SamplingTaskCompleted {
		return task, ErrTaskAlreadyComplete
	}
	if task.Status == domain.SamplingTaskClaimed && task.LeaseUntil.After(now) && task.LeaseHolder != holder {
		return task, ErrLeaseConflict
	}
	task.Status = domain.SamplingTaskClaimed
	task.LeaseHolder = holder
	task.LeaseUntil = now.Add(leaseFor)
	task.AttemptCount++
	task.Revision++
	q.tasks[taskID] = task
	return task, nil
}

func (q *Queue) Complete(_ context.Context, taskID, completionKey string) ([]domain.Sample, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	task, ok := q.tasks[taskID]
	if !ok {
		return nil, ErrTaskNotFound
	}
	if task.Status == domain.SamplingTaskCompleted {
		if task.CompletionKey == completionKey {
			return q.samplesFor(task.CompletedBarcodes), nil
		}
		return nil, ErrCompletionConflict
	}
	var created []domain.Sample
	for i, purpose := range task.TargetPurposes {
		barcode := DeterministicBarcode(task.BatchID, purpose, 1, i+1)
		sample := domain.Sample{
			Barcode:        barcode,
			BatchID:        task.BatchID,
			ParentBarcode:  task.ParentBarcode,
			Purpose:        purpose,
			SamplingTaskID: task.ID,
			AttemptNo:      1,
			CreatedEventID: completionKey,
			Valid:          true,
		}
		q.samples[barcode] = sample
		task.CompletedBarcodes = append(task.CompletedBarcodes, barcode)
		created = append(created, sample)
	}
	task.Status = domain.SamplingTaskCompleted
	task.CompletionKey = completionKey
	task.Revision++
	q.tasks[taskID] = task
	return created, nil
}

func (q *Queue) RecoverExpired(_ context.Context) []domain.SamplingTask {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.clock.Now().UTC()
	var recovered []domain.SamplingTask
	for id, task := range q.tasks {
		if task.Status == domain.SamplingTaskClaimed && !task.LeaseUntil.After(now) {
			task.Status = domain.SamplingTaskOpen
			task.LeaseHolder = ""
			task.Revision++
			q.tasks[id] = task
			recovered = append(recovered, task)
		}
	}
	return recovered
}

func (q *Queue) FindSample(barcode string) (domain.Sample, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	sample, ok := q.samples[barcode]
	return sample, ok
}

func (q *Queue) samplesFor(barcodes []string) []domain.Sample {
	samples := make([]domain.Sample, 0, len(barcodes))
	for _, barcode := range barcodes {
		samples = append(samples, q.samples[barcode])
	}
	return samples
}

func DeterministicBarcode(batchID string, purpose domain.SamplePurpose, attemptNo, ordinal int) string {
	clean := strings.NewReplacer("-", "", "_", "").Replace(batchID)
	return fmt.Sprintf("%s-%s-A%02d-%02d", strings.ToUpper(clean), purpose, attemptNo, ordinal)
}
