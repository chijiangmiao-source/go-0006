package app

import (
	"context"
	"fmt"

	"seed-lot-release-lineage/internal/domain"
)

func (s *Service) BatchSummary(ctx context.Context, batchID string) (domain.BatchSummary, bool, error) {
	batch, ok, err := s.repo.FindBatch(ctx, batchID)
	if err != nil || !ok {
		return domain.BatchSummary{}, ok, err
	}
	results, err := s.repo.ResultsForBatch(ctx, batchID)
	if err != nil {
		return domain.BatchSummary{}, false, err
	}
	decision, _ := s.rules.Evaluate(batch, results)
	ruleSet, ok := s.rules.RuleByVersion(batch.RuleVersion)
	if !ok {
		return domain.BatchSummary{}, false, fmt.Errorf("rule version %s not found", batch.RuleVersion)
	}
	return domain.SummarizeBatch(batch, ruleSet.RequiredTests, results, decision), true, nil
}

func (s *Service) Lineage(ctx context.Context, batchID string) (domain.LineageGraph, bool, error) {
	if _, ok, err := s.repo.FindBatch(ctx, batchID); err != nil || !ok {
		return domain.LineageGraph{}, ok, err
	}
	samples, err := s.repo.SamplesForBatch(ctx, batchID)
	if err != nil {
		return domain.LineageGraph{}, false, err
	}
	return domain.BuildLineage(batchID, samples), true, nil
}

func (s *Service) Events(ctx context.Context, batchID string) ([]domain.DomainEvent, error) {
	return s.repo.EventsForBatch(ctx, batchID)
}
