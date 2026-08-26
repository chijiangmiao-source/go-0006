package publictests

import (
	"context"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/store"
)

func TestBatchFlowCompleteReleaseSequence(t *testing.T) {
	ctx := context.Background()
	svc, clock := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	working := samples[1].Barcode
	postResults(t, ctx, svc, working, map[string]float64{"purity": 99, "germination": 91, "moisture": 10})
	summary, ok, err := svc.BatchSummary(ctx, created.BatchID)
	if err != nil || !ok {
		t.Fatalf("summary failed ok=%v err=%v", ok, err)
	}
	if summary.Status != domain.StatusReleased {
		t.Fatalf("expected release got %#v", summary)
	}
	assertStatuses(t, ctx, svc, created.BatchID, domain.StatusSplitPending, domain.StatusTesting, domain.StatusReleased)
	clock.Advance(time.Second)
}

func TestBatchFlowHardThresholdReturnSequence(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	postResults(t, ctx, svc, samples[1].Barcode, map[string]float64{"purity": 80, "germination": 91, "moisture": 10})
	summary, _, err := svc.BatchSummary(ctx, created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != domain.StatusReturned {
		t.Fatalf("expected returned got %#v", summary)
	}
	assertStatuses(t, ctx, svc, created.BatchID, domain.StatusSplitPending, domain.StatusTesting, domain.StatusReturned)
}

func TestBatchFlowConfirmedContaminationQuarantinesFirst(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	receipts, err := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
		SourceEventID:      "contam-1",
		SampleBarcode:      samples[1].Barcode,
		TestCode:           "contamination",
		ReplicateNo:        1,
		Value:              1,
		Unit:               "flag",
		ContaminationLevel: domain.ContaminationConfirmed,
	}})
	if err != nil || receipts[0].Status != domain.InstrumentEventAccepted {
		t.Fatalf("contamination receipt %#v err=%v", receipts, err)
	}
	summary, _, err := svc.BatchSummary(ctx, created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != domain.StatusQuarantined || summary.LockEpoch == 0 {
		t.Fatalf("expected locked quarantine got %#v", summary)
	}
	assertStatuses(t, ctx, svc, created.BatchID, domain.StatusSplitPending, domain.StatusTesting, domain.StatusQuarantined)
}

func newPublicService(t *testing.T) (*app.Service, *store.FixedClock) {
	t.Helper()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 8, 0, 0, 0, time.UTC))
	svc, err := app.New(context.Background(), app.Options{Clock: clock, IDs: store.NewSequenceIDs()})
	if err != nil {
		t.Fatal(err)
	}
	return svc, clock
}

func submitAndSplit(t *testing.T, ctx context.Context, svc *app.Service) (app.BatchCreated, []domain.Sample) {
	t.Helper()
	created, problems, err := svc.SubmitBatch(ctx, app.BatchSubmission{
		IdempotencyKey: "submit-" + time.Now().UTC().Format("150405.000000000"),
		Source:         domain.SourceInfo{SourceLotID: "lot", MaterialID: "mat", HarvestAt: time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC)},
		MaterialType:   "corn",
		TestPlan: []domain.TestPlanItem{
			{TestCode: "purity", ReplicateNo: 1, AttemptNo: 1},
			{TestCode: "germination", ReplicateNo: 1, AttemptNo: 1},
			{TestCode: "moisture", ReplicateNo: 1, AttemptNo: 1},
		},
	})
	if err != nil {
		t.Fatalf("submit failed problems=%#v err=%v", problems, err)
	}
	if _, err := svc.ClaimSamplingTask(ctx, created.InitialSamplingTask, "worker", time.Minute); err != nil {
		t.Fatal(err)
	}
	samples, err := svc.CompleteSamplingTask(ctx, created.InitialSamplingTask, "complete-"+created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	return created, samples
}

func postResults(t *testing.T, ctx context.Context, svc *app.Service, sample string, values map[string]float64) {
	t.Helper()
	var events []instrument.RawEvent
	for code, value := range values {
		events = append(events, instrument.RawEvent{SourceEventID: "evt-" + code + "-" + sample, SampleBarcode: sample, TestCode: code, ReplicateNo: 1, Value: value, Unit: "%"})
	}
	receipts, err := svc.ReceiveInstrumentEvents(ctx, events)
	if err != nil {
		t.Fatal(err)
	}
	for _, receipt := range receipts {
		if receipt.Status != domain.InstrumentEventAccepted {
			t.Fatalf("expected accepted receipt got %#v", receipt)
		}
	}
}

func assertStatuses(t *testing.T, ctx context.Context, svc *app.Service, batchID string, want ...domain.BatchStatus) {
	t.Helper()
	events, err := svc.Events(ctx, batchID)
	if err != nil {
		t.Fatal(err)
	}
	var got []domain.BatchStatus
	for _, event := range events {
		if event.FromStatus != event.ToStatus {
			got = append(got, event.ToStatus)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("status length got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("statuses got %v want %v", got, want)
		}
	}
}
