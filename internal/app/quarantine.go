package app

import (
	"context"
	"errors"

	"seed-lot-release-lineage/internal/domain"
)

type UnlockRequest struct {
	ExpectedRevision uint64   `json:"expected_revision"`
	Disposition      string   `json:"disposition"`
	ConfirmationIDs  []string `json:"confirmation_event_ids"`
}

func (s *Service) UnlockQuarantine(ctx context.Context, batchID string, req UnlockRequest) (domain.Batch, error) {
	batch, ok, err := s.repo.FindBatch(ctx, batchID)
	if err != nil {
		return batch, err
	}
	if !ok {
		return batch, errors.New("batch not found")
	}
	results, err := s.repo.ResultsForBatch(ctx, batch.ID)
	if err != nil {
		return batch, err
	}
	confirmations := filterConfirmations(results, req.ConfirmationIDs)
	quarantine := s.handling.NewQuarantineCase(batch, "unlock")
	quarantine.RequiredRevision = batch.Revision
	if err := s.handling.ValidateUnlock(batch, quarantine, req.ExpectedRevision, req.Disposition, confirmations); err != nil {
		return batch, err
	}
	updated, _, err := s.recordTransition(ctx, batch, batch.Status, domain.StatusEvaluating, "quarantine.unlocked", req.Disposition, "handling")
	if err != nil {
		return batch, err
	}
	_, _ = s.evaluateAndPersist(ctx, updated, "quarantine.unlocked")
	return updated, nil
}

func filterConfirmations(results []domain.NormalizedResult, ids []string) []domain.NormalizedResult {
	if len(ids) == 0 {
		return nil
	}
	allowed := map[string]bool{}
	for _, id := range ids {
		allowed[id] = true
	}
	var filtered []domain.NormalizedResult
	for _, result := range results {
		if allowed[result.SourceEventID] {
			filtered = append(filtered, result)
		}
	}
	return filtered
}
