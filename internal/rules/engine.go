package rules

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

var ErrNoRuleSet = errors.New("no published rule set effective for accepted time")

type Engine struct {
	sets []domain.RuleSet
}

func NewEngine(sets []domain.RuleSet) (*Engine, error) {
	copied := append([]domain.RuleSet(nil), sets...)
	sort.Slice(copied, func(i, j int) bool {
		return copied[i].EffectiveAt.Before(copied[j].EffectiveAt)
	})
	return &Engine{sets: copied}, nil
}

func (e *Engine) SelectRuleSet(acceptedAt time.Time) (domain.RuleSet, bool) {
	var selected domain.RuleSet
	found := false
	for _, set := range e.sets {
		if !set.Published {
			continue
		}
		if !acceptedAt.Before(set.EffectiveAt) {
			selected = set
			found = true
		}
	}
	return selected, found
}

func (e *Engine) MustSelectRuleSet(acceptedAt time.Time) (domain.RuleSet, error) {
	set, ok := e.SelectRuleSet(acceptedAt)
	if !ok {
		return domain.RuleSet{}, ErrNoRuleSet
	}
	return set, nil
}

func (e *Engine) CanTransition(from, to domain.BatchStatus) bool {
	for _, allowed := range transitionTable[from] {
		if allowed == to {
			return true
		}
	}
	return false
}

func (e *Engine) Evaluate(batch domain.Batch, results []domain.NormalizedResult) (domain.DecisionRecord, error) {
	record := domain.DecisionRecord{
		BatchID:        batch.ID,
		Completeness:   map[string]bool{},
		FromStatus:     batch.Status,
		ToStatus:       batch.Status,
		BatchRevision:  batch.Revision,
		LockEpoch:      batch.LockEpoch,
		RuleVersion:    batch.RuleVersion,
		RuleHash:       batch.RuleHash,
		FailureReasons: []string{},
	}
	if batch.Status.Locked() {
		record.InputSummary = "locked projection accepts facts without conclusion change"
		return record, nil
	}

	set, ok := e.RuleByVersion(batch.RuleVersion)
	if !ok {
		return record, fmt.Errorf("rule version %q not loaded", batch.RuleVersion)
	}

	latest := map[string]domain.NormalizedResult{}
	for _, result := range results {
		if result.BatchID != batch.ID {
			continue
		}
		if result.ContaminationLevel == domain.ContaminationConfirmed {
			record.ToStatus = domain.StatusQuarantined
			record.ContaminationHit = true
			record.FailureReasons = append(record.FailureReasons, "confirmed contamination")
			record.InputSummary = "confirmed contamination has priority"
			return ensureTransition(e, record)
		}
		key := result.TestCode
		if current, exists := latest[key]; !exists || result.AttemptNo >= current.AttemptNo {
			latest[key] = result
		}
	}

	for _, issue := range e.parallelIssues(set, results, batch.ID) {
		record.ToStatus = domain.StatusRetestPending
		record.RetestNeeded = true
		record.FailureReasons = append(record.FailureReasons, issue)
	}
	for _, code := range set.RequiredTests {
		result, exists := latest[code]
		record.Completeness[code] = exists
		if !exists {
			record.ToStatus = domain.StatusTesting
			record.FailureReasons = append(record.FailureReasons, "missing "+code)
			continue
		}
		if result.QualityFlag == domain.QualityRecoverable {
			record.ToStatus = domain.StatusRetestPending
			record.RetestNeeded = true
			record.FailureReasons = append(record.FailureReasons, "recoverable "+code)
			continue
		}
		rule, hasRule := set.Thresholds[code]
		if hasRule && outside(result.Value, rule.Min, rule.Max) {
			if rule.Retestable && inside(result.Value, rule.CriticalLow, rule.CriticalHigh) {
				record.ToStatus = domain.StatusRetestPending
				record.RetestNeeded = true
				record.FailureReasons = append(record.FailureReasons, "critical "+code)
			} else {
				record.ToStatus = domain.StatusReturned
				record.FailureReasons = append(record.FailureReasons, "threshold "+code)
			}
		}
	}
	if len(record.FailureReasons) == 0 {
		record.ToStatus = domain.StatusReleased
	}
	record.InputSummary = strings.Join(record.FailureReasons, ";")
	return ensureTransition(e, record)
}

func ensureTransition(e *Engine, record domain.DecisionRecord) (domain.DecisionRecord, error) {
	if record.FromStatus == record.ToStatus {
		return record, nil
	}
	if !e.CanTransition(record.FromStatus, record.ToStatus) {
		return record, fmt.Errorf("illegal transition %s -> %s", record.FromStatus, record.ToStatus)
	}
	return record, nil
}

func (e *Engine) RuleByVersion(version string) (domain.RuleSet, bool) {
	for _, set := range e.sets {
		if set.Version == version {
			return set, true
		}
	}
	return domain.RuleSet{}, false
}

func outside(v, min, max float64) bool {
	return v < min || v > max
}

func inside(v, min, max float64) bool {
	return v >= min && v <= max
}

var transitionTable = map[domain.BatchStatus][]domain.BatchStatus{
	domain.StatusAccepted:      {domain.StatusSplitPending, domain.StatusTesting, domain.StatusQuarantined},
	domain.StatusSplitPending:  {domain.StatusTesting, domain.StatusQuarantined},
	domain.StatusTesting:       {domain.StatusEvaluating, domain.StatusRetestPending, domain.StatusQuarantined, domain.StatusReleased, domain.StatusReturned},
	domain.StatusEvaluating:    {domain.StatusTesting, domain.StatusRetestPending, domain.StatusQuarantined, domain.StatusReleased, domain.StatusReturned},
	domain.StatusRetestPending: {domain.StatusTesting, domain.StatusEvaluating, domain.StatusQuarantined, domain.StatusReleased, domain.StatusReturned},
	domain.StatusQuarantined:   {domain.StatusEvaluating},
}
