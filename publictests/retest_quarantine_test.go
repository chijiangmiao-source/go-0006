package publictests

import (
	"context"
	"errors"
	"testing"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/handling"
	"seed-lot-release-lineage/internal/instrument"
)

func TestCriticalValueCreatesRetestPending(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	postResults(t, ctx, svc, samples[1].Barcode, map[string]float64{"purity": 96, "germination": 91, "moisture": 10})
	summary, _, err := svc.BatchSummary(ctx, created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != domain.StatusRetestPending {
		t.Fatalf("expected retest pending got %#v", summary)
	}
	lineage, _, _ := svc.Lineage(ctx, created.BatchID)
	if len(lineage.Nodes) < 6 {
		t.Fatalf("expected derived retest lineage got %#v", lineage)
	}
}

func TestParallelDifferenceCreatesRetestPending(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	events := []instrument.RawEvent{
		{SourceEventID: "purity-r1", SampleBarcode: samples[1].Barcode, TestCode: "purity", ReplicateNo: 1, Value: 99, Unit: "%"},
		{SourceEventID: "purity-r2", SampleBarcode: samples[2].Barcode, TestCode: "purity", ReplicateNo: 2, Value: 96, Unit: "%"},
		{SourceEventID: "germ", SampleBarcode: samples[1].Barcode, TestCode: "germination", ReplicateNo: 1, Value: 91, Unit: "%"},
		{SourceEventID: "moist", SampleBarcode: samples[1].Barcode, TestCode: "moisture", ReplicateNo: 1, Value: 10, Unit: "%"},
	}
	if _, err := svc.ReceiveInstrumentEvents(ctx, events); err != nil {
		t.Fatal(err)
	}
	summary, _, _ := svc.BatchSummary(ctx, created.BatchID)
	if summary.Status != domain.StatusRetestPending {
		t.Fatalf("expected parallel retest got %#v", summary)
	}
}

func TestRecoverableExceptionCorrectionAccepted(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	_, samples := submitAndSplit(t, ctx, svc)
	receipts, err := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
		SourceEventID: "recoverable", SampleBarcode: samples[1].Barcode, TestCode: "purity", ReplicateNo: 1, Value: 97, Unit: "%", QualityFlag: domain.QualityRecoverable,
	}})
	if err != nil || receipts[0].Status != domain.InstrumentEventAccepted {
		t.Fatalf("recoverable receipt %#v err=%v", receipts, err)
	}
	correction, err := svc.CorrectInstrumentEvent(ctx, "recoverable", instrument.RawEvent{
		SourceEventID: "recoverable-corrected", SampleBarcode: samples[1].Barcode, TestCode: "purity", ReplicateNo: 1, AttemptNo: 2, Value: 99, Unit: "%",
	})
	if err != nil || correction.Status != domain.InstrumentEventAccepted {
		t.Fatalf("correction %#v err=%v", correction, err)
	}
}

func TestUnlockPreconditionsRequireDispositionConfirmationAndRevision(t *testing.T) {
	manager := handling.NewManager(nilIDs{})
	batch := domain.Batch{ID: "batch-1", Status: domain.StatusQuarantined, Revision: 4}
	quarantine := domain.QuarantineCase{BatchID: "batch-1", RequiredRevision: 4}
	confirmation := result("batch-1", "s", "contamination", 0, domain.ContaminationNone)
	if err := manager.ValidateUnlock(batch, quarantine, 3, "disposed", []domain.NormalizedResult{confirmation}); !errors.Is(err, handling.ErrRevisionConflict) {
		t.Fatalf("expected revision conflict got %v", err)
	}
	if err := manager.ValidateUnlock(batch, quarantine, 4, "", []domain.NormalizedResult{confirmation}); !errors.Is(err, handling.ErrDispositionEmpty) {
		t.Fatalf("expected disposition error got %v", err)
	}
	if err := manager.ValidateUnlock(batch, quarantine, 4, "disposed", nil); !errors.Is(err, handling.ErrConfirmationMissing) {
		t.Fatalf("expected confirmation error got %v", err)
	}
}

func TestLockedLateResultKeepsConclusion(t *testing.T) {
	late := handling.ClassifyLateResult(domain.Batch{ID: "batch-1", Status: domain.StatusReleased, LockEpoch: 2}, result("batch-1", "s", "purity", 80, domain.ContaminationNone))
	if !late.AcceptedFact || late.ChangesStatus || late.ObservedEpoch != 2 {
		t.Fatalf("late classification changed locked conclusion: %#v", late)
	}
}

type nilIDs struct{}

func (nilIDs) NewID(prefix string) string { return prefix + "-nil" }
