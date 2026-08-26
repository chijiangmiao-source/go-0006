package handling

import (
	"errors"
	"fmt"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/sampling"
)

var (
	ErrBatchLocked         = errors.New("batch is locked for decision changes")
	ErrRevisionConflict    = errors.New("expected revision does not match quarantine lock")
	ErrDispositionEmpty    = errors.New("disposition record is required")
	ErrConfirmationMissing = errors.New("confirmation result is required")
)

type Manager struct {
	ids domain.IDGenerator
}

func NewManager(ids domain.IDGenerator) *Manager {
	return &Manager{ids: ids}
}

func (m *Manager) NewRetestCase(batch domain.Batch, reason string, source domain.NormalizedResult, remaining int) (domain.RetestCase, domain.Sample, error) {
	if batch.Status.Locked() {
		return domain.RetestCase{}, domain.Sample{}, ErrBatchLocked
	}
	if remaining < 0 {
		remaining = 0
	}
	barcode := sampling.DeterministicBarcode(batch.ID, domain.SampleRetest, source.AttemptNo+1, source.ReplicateNo)
	sample := domain.Sample{
		Barcode:       barcode,
		BatchID:       batch.ID,
		ParentBarcode: source.SampleBarcode,
		Purpose:       domain.SampleRetest,
		AttemptNo:     source.AttemptNo + 1,
		Valid:         true,
	}
	return domain.RetestCase{
		ID:                    m.ids.NewID("retest"),
		BatchID:               batch.ID,
		Reason:                reason,
		DerivedSampleBarcode:  barcode,
		ConfirmationTestCodes: []string{source.TestCode},
		RemainingAttempts:     remaining,
	}, sample, nil
}

func (m *Manager) NewQuarantineCase(batch domain.Batch, reason string) domain.QuarantineCase {
	return domain.QuarantineCase{
		ID:               m.ids.NewID("quarantine"),
		BatchID:          batch.ID,
		Reason:           reason,
		RequiredRevision: batch.Revision,
	}
}

func (m *Manager) ValidateUnlock(batch domain.Batch, quarantine domain.QuarantineCase, expectedRevision uint64, disposition string, confirmations []domain.NormalizedResult) error {
	if batch.Status != domain.StatusQuarantined {
		return fmt.Errorf("batch status %s is not quarantined", batch.Status)
	}
	if quarantine.RequiredRevision != expectedRevision || batch.Revision != expectedRevision {
		return ErrRevisionConflict
	}
	if disposition == "" {
		return ErrDispositionEmpty
	}
	if len(confirmations) == 0 {
		return ErrConfirmationMissing
	}
	for _, result := range confirmations {
		if result.BatchID == batch.ID && result.ContaminationLevel != domain.ContaminationConfirmed {
			return nil
		}
	}
	return ErrConfirmationMissing
}
