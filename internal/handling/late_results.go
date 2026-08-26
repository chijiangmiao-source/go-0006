package handling

import "seed-lot-release-lineage/internal/domain"

type LateResultDecision struct {
	Result        domain.NormalizedResult
	AcceptedFact  bool
	ChangesStatus bool
	Reason        string
	ObservedEpoch uint64
}

func ClassifyLateResult(batch domain.Batch, result domain.NormalizedResult) LateResultDecision {
	decision := LateResultDecision{
		Result:        result,
		AcceptedFact:  true,
		ObservedEpoch: batch.LockEpoch,
	}
	if !batch.Status.Locked() {
		decision.ChangesStatus = true
		decision.Reason = "batch projection is open"
		return decision
	}
	decision.ChangesStatus = false
	decision.Reason = "locked projection records fact without changing conclusion"
	return decision
}

func CanCreateRetest(batch domain.Batch, existing []domain.RetestCase, limit int) bool {
	if batch.Status.Locked() {
		return false
	}
	open := 0
	for _, retest := range existing {
		if retest.BatchID == batch.ID && retest.ClosedEventID == "" {
			open++
		}
	}
	return open < limit
}
