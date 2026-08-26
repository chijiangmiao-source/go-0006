package sampling

import (
	"time"

	"seed-lot-release-lineage/internal/domain"
)

type LeaseDecision struct {
	Task   domain.SamplingTask
	Change bool
	Err    error
}

func ApplyLease(task domain.SamplingTask, holder string, now time.Time, leaseFor time.Duration) LeaseDecision {
	if task.Status == domain.SamplingTaskCompleted {
		return LeaseDecision{Task: task, Err: ErrTaskAlreadyComplete}
	}
	if task.Status == domain.SamplingTaskClaimed && task.LeaseUntil.After(now) && task.LeaseHolder != holder {
		return LeaseDecision{Task: task, Err: ErrLeaseConflict}
	}
	task.Status = domain.SamplingTaskClaimed
	task.LeaseHolder = holder
	task.LeaseUntil = now.UTC().Add(leaseFor)
	task.AttemptCount++
	task.Revision++
	return LeaseDecision{Task: task, Change: true}
}

func ExpireLease(task domain.SamplingTask, now time.Time) (domain.SamplingTask, bool) {
	if task.Status != domain.SamplingTaskClaimed || task.LeaseUntil.After(now.UTC()) {
		return task, false
	}
	task.Status = domain.SamplingTaskOpen
	task.LeaseHolder = ""
	task.LeaseUntil = time.Time{}
	task.Revision++
	return task, true
}
