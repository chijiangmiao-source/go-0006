package publictests

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/sampling"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_PendingAssociationRecovery(t *testing.T) {
	cases := []struct {
		name              string
		createAssociation bool
		restarts          int
		redeliver         bool
	}{
		{name: "due events are replayed after their sample appears", createAssociation: true, restarts: 1},
		{name: "repeated startup and delivery have no duplicate effects", createAssociation: true, restarts: 2, redeliver: true},
		{name: "an event still missing its sample remains scheduled", restarts: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 18, 0, 0, 0, time.UTC))
			ids := store.NewSequenceIDs()
			path := filepath.Join(t.TempDir(), "recovery.db")
			repo, err := store.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			svc, err := app.New(ctx, app.Options{Clock: clock, IDs: ids, Repo: repo})
			if err != nil {
				t.Fatal(err)
			}

			batchID := "batch-000001"
			barcode := sampling.DeterministicBarcode(batchID, domain.SampleWorking, 1, 2)
			events := []instrument.RawEvent{
				{SourceEventID: "early-purity", SampleBarcode: barcode, TestCode: "purity", ReplicateNo: 1, AttemptNo: 1, Value: 99, Unit: "%"},
				{SourceEventID: "early-germination", SampleBarcode: barcode, TestCode: "germination", ReplicateNo: 1, AttemptNo: 1, Value: 91, Unit: "%"},
				{SourceEventID: "early-moisture", SampleBarcode: barcode, TestCode: "moisture", ReplicateNo: 1, AttemptNo: 1, Value: 10, Unit: "%"},
			}
			receipts, err := svc.ReceiveInstrumentEvents(ctx, events)
			if err != nil {
				t.Fatal(err)
			}
			for _, receipt := range receipts {
				if receipt.Status != domain.InstrumentEventPendingAssociation {
					t.Fatalf("early event %s: got status %s, want pending_association", receipt.SourceEventID, receipt.Status)
				}
			}

			if tc.createAssociation {
				created, problems, err := svc.SubmitBatch(ctx, app.BatchSubmission{
					IdempotencyKey: "create-late-batch",
					Source: domain.SourceInfo{
						SourceLotID: "lot-late",
						MaterialID:  "material-late",
						HarvestAt:   clock.Now().Add(-24 * time.Hour),
					},
					MaterialType: "corn",
					TestPlan: []domain.TestPlanItem{
						{TestCode: "purity", ReplicateNo: 1, AttemptNo: 1},
						{TestCode: "germination", ReplicateNo: 1, AttemptNo: 1},
						{TestCode: "moisture", ReplicateNo: 1, AttemptNo: 1},
					},
				})
				if err != nil {
					t.Fatalf("create late batch: problems=%#v err=%v", problems, err)
				}
				if created.BatchID != batchID {
					t.Fatalf("created batch %q, predicted %q", created.BatchID, batchID)
				}
				if _, err := svc.ClaimSamplingTask(ctx, created.InitialSamplingTask, "worker", time.Minute); err != nil {
					t.Fatal(err)
				}
				samples, err := svc.CompleteSamplingTask(ctx, created.InitialSamplingTask, "complete-late-batch")
				if err != nil {
					t.Fatal(err)
				}
				if len(samples) < 2 || samples[1].Barcode != barcode {
					t.Fatalf("working sample mismatch: got %#v, want barcode %s", samples, barcode)
				}
			}

			clock.Advance(time.Second)
			if err := repo.Close(); err != nil {
				t.Fatal(err)
			}
			for restart := 0; restart < tc.restarts; restart++ {
				repo, err = store.OpenSQLite(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				svc, err = app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: repo})
				if err != nil {
					t.Fatal(err)
				}
				if restart+1 < tc.restarts {
					if err := repo.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			defer repo.Close()

			if !tc.createAssociation {
				pending, err := repo.PendingInbox(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if len(pending) != len(events) {
					t.Fatalf("pending events were lost: got %d, want %d", len(pending), len(events))
				}
				for _, record := range pending {
					if record.RetryCount < 1 || record.RetryCount > tc.restarts || !record.AvailableAt.After(clock.Now()) {
						t.Fatalf("retry was not advanced with bounded scheduling: %#v", record)
					}
				}
				return
			}

			if tc.redeliver {
				if _, err := svc.ReceiveInstrumentEvents(ctx, events); err != nil {
					t.Fatal(err)
				}
			}
			results, err := repo.ResultsForBatch(ctx, batchID)
			if err != nil {
				t.Fatal(err)
			}
			if len(results) != len(events) {
				t.Fatalf("normalized results after recovery: got %d, want %d", len(results), len(events))
			}
			summary, ok, err := svc.BatchSummary(ctx, batchID)
			if err != nil || !ok {
				t.Fatalf("batch summary: ok=%v err=%v", ok, err)
			}
			if summary.Status != domain.StatusReleased {
				t.Fatalf("pending results did not reach the batch decision: got %s, want %s", summary.Status, domain.StatusReleased)
			}
			pending, err := repo.PendingInbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(pending) != 0 {
				t.Fatalf("processed events remain pending: %#v", pending)
			}
			domainEvents, err := repo.EventsForBatch(ctx, batchID)
			if err != nil {
				t.Fatal(err)
			}
			releases := 0
			for _, event := range domainEvents {
				if event.ToStatus == domain.StatusReleased && event.FromStatus != event.ToStatus {
					releases++
				}
			}
			if releases != 1 {
				t.Fatalf("release transition count: got %d, want 1; events=%#v", releases, domainEvents)
			}
			outbox, err := repo.Outbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			releaseNotifications := 0
			for _, record := range outbox {
				if record.Notification == string(domain.StatusReleased) {
					releaseNotifications++
				}
			}
			if releaseNotifications != 1 {
				t.Fatalf("release notification count: got %d, want 1; outbox=%#v", releaseNotifications, outbox)
			}
		})
	}
}
