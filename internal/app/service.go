package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/handling"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/notify"
	"seed-lot-release-lineage/internal/rules"
	"seed-lot-release-lineage/internal/store"
)

type Service struct {
	clock      domain.Clock
	ids        domain.IDGenerator
	repo       store.Repository
	rules      *rules.Engine
	normalizer *instrument.Normalizer
	handling   *handling.Manager
	notify     *notify.Service
}

type Options struct {
	Clock domain.Clock
	IDs   domain.IDGenerator
	Repo  store.Repository
	Rules *rules.Engine
}

func New(ctx context.Context, options Options) (*Service, error) {
	clock := options.Clock
	if clock == nil {
		clock = realClock{}
	}
	ids := options.IDs
	if ids == nil {
		ids = store.NewSequenceIDs()
	}
	engine := options.Rules
	if engine == nil {
		var err error
		engine, err = rules.NewEngine([]domain.RuleSet{DefaultRuleSet(clock.Now())})
		if err != nil {
			return nil, err
		}
	}
	repo := options.Repo
	if repo == nil {
		repo = store.NewMemory()
	}
	service := &Service{
		clock:      clock,
		ids:        ids,
		repo:       repo,
		rules:      engine,
		normalizer: instrument.NewNormalizer(clock),
		handling:   handling.NewManager(ids),
		notify:     notify.NewService(clock),
	}
	_, err := service.Recover(ctx)
	return service, err
}

func (s *Service) Repository() store.Repository {
	return s.repo
}

func (s *Service) Recover(ctx context.Context) (store.RecoveryReport, error) {
	return store.Recover(ctx, s.repo, s.clock.Now())
}

func (s *Service) Readiness(ctx context.Context) error {
	_, err := s.Recover(ctx)
	return err
}

func (s *Service) recordTransition(ctx context.Context, batch domain.Batch, from, to domain.BatchStatus, typ, trigger, source string) (domain.Batch, domain.DomainEvent, error) {
	if from != to && !s.rules.CanTransition(from, to) {
		return batch, domain.DomainEvent{}, fmt.Errorf("illegal transition %s -> %s", from, to)
	}
	event, err := s.repo.AppendDomainEvent(ctx, domain.DomainEvent{
		BatchID:    batch.ID,
		Type:       typ,
		FromStatus: from,
		ToStatus:   to,
		RuleHash:   batch.RuleHash,
		TriggerID:  trigger,
		Source:     source,
		OccurredAt: s.clock.Now().UTC(),
	})
	if err != nil {
		return batch, event, err
	}
	if from != to {
		batch.Status = to
		batch.Revision++
		if to.Locked() {
			batch.LockEpoch++
		}
		if err := s.repo.SaveBatch(ctx, batch); err != nil {
			return batch, event, err
		}
		out := s.notify.NewRecord(batch.ID, event.Sequence, string(to))
		if err := s.repo.SaveOutbox(ctx, out); err != nil {
			return batch, event, err
		}
	}
	return batch, event, nil
}

func (s *Service) evaluateAndPersist(ctx context.Context, batch domain.Batch, triggerID string) (domain.DecisionRecord, error) {
	results, err := s.repo.ResultsForBatch(ctx, batch.ID)
	if err != nil {
		return domain.DecisionRecord{}, err
	}
	decision, err := s.rules.Evaluate(batch, results)
	if err != nil {
		return decision, err
	}
	if decision.ToStatus != batch.Status {
		_, _, err = s.recordTransition(ctx, batch, batch.Status, decision.ToStatus, "batch.decision", triggerID, "rules")
		if err != nil {
			return decision, err
		}
	}
	if decision.RetestNeeded {
		_, _ = s.createRetestForDecision(ctx, batch, decision, results)
	}
	return decision, nil
}

func (s *Service) createRetestForDecision(ctx context.Context, batch domain.Batch, decision domain.DecisionRecord, results []domain.NormalizedResult) (domain.RetestCase, error) {
	var source domain.NormalizedResult
	for _, result := range results {
		if result.BatchID == batch.ID {
			source = result
			break
		}
	}
	if source.SourceEventID == "" {
		return domain.RetestCase{}, errors.New("no source result for retest")
	}
	retest, sample, err := s.handling.NewRetestCase(batch, decision.InputSummary, source, 1)
	if err != nil {
		return retest, err
	}
	if err := s.repo.SaveSample(ctx, sample); err != nil {
		return retest, err
	}
	return retest, nil
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().UTC()
}
