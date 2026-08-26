package app

import (
	"context"
	"errors"
	"time"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/sampling"
)

var (
	ErrTaskNotFound       = errors.New("sampling task not found")
	ErrSamplingLeaseTaken = errors.New("sampling task lease conflict")
)

func (s *Service) ClaimSamplingTask(ctx context.Context, taskID, holder string, leaseFor time.Duration) (domain.SamplingTask, error) {
	task, ok, err := s.repo.FindSamplingTask(ctx, taskID)
	if err != nil {
		return task, err
	}
	if !ok {
		return task, ErrTaskNotFound
	}
	now := s.clock.Now().UTC()
	if task.Status == domain.SamplingTaskCompleted {
		return task, sampling.ErrTaskAlreadyComplete
	}
	if task.Status == domain.SamplingTaskClaimed && task.LeaseUntil.After(now) && task.LeaseHolder != holder {
		return task, ErrSamplingLeaseTaken
	}
	task.Status = domain.SamplingTaskClaimed
	task.LeaseHolder = holder
	task.LeaseUntil = now.Add(leaseFor)
	task.AttemptCount++
	task.Revision++
	if err := s.repo.SaveSamplingTask(ctx, task); err != nil {
		return task, err
	}
	return task, nil
}

func (s *Service) CompleteSamplingTask(ctx context.Context, taskID, completionKey string) ([]domain.Sample, error) {
	task, ok, err := s.repo.FindSamplingTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrTaskNotFound
	}
	if task.Status == domain.SamplingTaskCompleted {
		if task.CompletionKey == completionKey {
			return s.samplesByBarcode(ctx, task.CompletedBarcodes)
		}
		return nil, sampling.ErrCompletionConflict
	}
	var samples []domain.Sample
	for i, purpose := range task.TargetPurposes {
		barcode := sampling.DeterministicBarcode(task.BatchID, purpose, 1, i+1)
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
		if err := s.repo.SaveSample(ctx, sample); err != nil {
			return nil, err
		}
		task.CompletedBarcodes = append(task.CompletedBarcodes, barcode)
		samples = append(samples, sample)
	}
	task.Status = domain.SamplingTaskCompleted
	task.CompletionKey = completionKey
	task.Revision++
	if err := s.repo.SaveSamplingTask(ctx, task); err != nil {
		return nil, err
	}
	batch, ok, err := s.repo.FindBatch(ctx, task.BatchID)
	if err == nil && ok && batch.Status == domain.StatusSplitPending {
		_, _, err = s.recordTransition(ctx, batch, batch.Status, domain.StatusTesting, "sampling.completed", completionKey, "sampling")
	}
	return samples, err
}

func (s *Service) RecoverExpiredSampling(ctx context.Context) ([]domain.SamplingTask, error) {
	tasks, err := s.repo.SamplingTasks(ctx)
	if err != nil {
		return nil, err
	}
	now := s.clock.Now().UTC()
	var recovered []domain.SamplingTask
	for _, task := range tasks {
		if task.Status == domain.SamplingTaskClaimed && !task.LeaseUntil.After(now) {
			task.Status = domain.SamplingTaskOpen
			task.LeaseHolder = ""
			task.LeaseUntil = time.Time{}
			task.Revision++
			if err := s.repo.SaveSamplingTask(ctx, task); err != nil {
				return nil, err
			}
			recovered = append(recovered, task)
		}
	}
	return recovered, nil
}

func (s *Service) samplesByBarcode(ctx context.Context, barcodes []string) ([]domain.Sample, error) {
	samples := make([]domain.Sample, 0, len(barcodes))
	for _, barcode := range barcodes {
		sample, ok, err := s.repo.FindSample(ctx, barcode)
		if err != nil {
			return nil, err
		}
		if ok {
			samples = append(samples, sample)
		}
	}
	return samples, nil
}
