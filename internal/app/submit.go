package app

import (
	"context"
	"errors"
	"strings"
	"time"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/sampling"
)

type BatchSubmission struct {
	IdempotencyKey string
	Source         domain.SourceInfo
	MaterialType   string
	Treatments     []domain.TreatmentStep
	TestPlan       []domain.TestPlanItem
}

type BatchCreated struct {
	BatchID             string             `json:"batch_id"`
	RuleVersion         string             `json:"rule_version"`
	Revision            uint64             `json:"revision"`
	InitialSamplingTask string             `json:"initial_sampling_task"`
	Status              domain.BatchStatus `json:"status"`
}

var ErrInvalidSubmission = errors.New("invalid batch submission")

func (s *Service) SubmitBatch(ctx context.Context, submission BatchSubmission) (BatchCreated, []domain.Problem, error) {
	submission.IdempotencyKey = strings.TrimSpace(submission.IdempotencyKey)
	if submission.IdempotencyKey == "" {
		return BatchCreated{}, []domain.Problem{domain.NewProblem("missing_idempotency_key", "Idempotency-Key", "idempotency key is required")}, ErrInvalidSubmission
	}
	problems := domain.ValidateBatchDraft(submission.Source, submission.MaterialType, submission.Treatments, submission.TestPlan)
	if len(problems) > 0 {
		return BatchCreated{}, problems, ErrInvalidSubmission
	}
	now := s.clock.Now().UTC()
	if submission.Source.HarvestAt.IsZero() {
		submission.Source.HarvestAt = now
	}
	ruleSet, err := s.rules.MustSelectRuleSet(now)
	if err != nil {
		return BatchCreated{}, nil, err
	}
	batchID := s.ids.NewID("batch")
	taskID := s.ids.NewID("sampling-task")
	rootBarcode := sampling.DeterministicBarcode(batchID, domain.SampleRoot, 1, 1)
	batch := domain.Batch{
		ID:                  batchID,
		Source:              submission.Source,
		MaterialType:        submission.MaterialType,
		AcceptedAt:          now,
		RuleVersion:         ruleSet.Version,
		RuleHash:            ruleSet.ContentHash,
		Status:              domain.StatusSplitPending,
		Revision:            1,
		TestingDeadline:     now.Add(72 * time.Hour),
		TreatmentSteps:      append([]domain.TreatmentStep(nil), submission.Treatments...),
		ExpectedTestPlan:    append([]domain.TestPlanItem(nil), submission.TestPlan...),
		InitialSamplingTask: taskID,
	}
	if err := s.repo.SaveBatch(ctx, batch); err != nil {
		return BatchCreated{}, nil, err
	}
	root := domain.Sample{Barcode: rootBarcode, BatchID: batchID, Purpose: domain.SampleRoot, AttemptNo: 1, Valid: true}
	if err := s.repo.SaveSample(ctx, root); err != nil {
		return BatchCreated{}, nil, err
	}
	task := domain.SamplingTask{
		ID:             taskID,
		BatchID:        batchID,
		ParentBarcode:  rootBarcode,
		TargetPurposes: []domain.SamplePurpose{domain.SamplePrimary, domain.SampleWorking, domain.SampleParallel, domain.SampleRetain},
		Status:         domain.SamplingTaskOpen,
	}
	if err := s.repo.SaveSamplingTask(ctx, task); err != nil {
		return BatchCreated{}, nil, err
	}
	if _, _, err := s.recordTransition(ctx, batch, domain.StatusAccepted, domain.StatusSplitPending, "batch.accepted", submission.IdempotencyKey, "api"); err != nil {
		return BatchCreated{}, nil, err
	}
	return BatchCreated{
		BatchID:             batch.ID,
		RuleVersion:         batch.RuleVersion,
		Revision:            batch.Revision,
		InitialSamplingTask: batch.InitialSamplingTask,
		Status:              batch.Status,
	}, nil, nil
}
