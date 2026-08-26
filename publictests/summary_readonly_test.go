package publictests

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/rules"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_GetBatchSummaryIsReadOnly(t *testing.T) {
	tests := []struct {
		name       string
		queryBatch string
	}{
		{name: "without summary query"},
		{name: "querying the result batch", queryBatch: "target"},
		{name: "querying another batch", queryBatch: "other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 8, 0, 0, 0, time.UTC))
			ids := store.NewSequenceIDs()
			repo := store.NewMemory()
			engine, err := rules.NewEngine([]domain.RuleSet{app.DefaultRuleSet(clock.Now())})
			if err != nil {
				t.Fatal(err)
			}
			svc, err := app.New(ctx, app.Options{Clock: clock, IDs: ids, Repo: repo, Rules: engine})
			if err != nil {
				t.Fatal(err)
			}
			server, err := api.NewServerWithRepository(ctx, clock, ids, repo, engine)
			if err != nil {
				t.Fatal(err)
			}

			target, targetSamples := submitAndSplit(t, ctx, svc)
			other, otherSamples := submitAndSplit(t, ctx, svc)
			for _, seeded := range []struct {
				batchID string
				sample  string
			}{
				{batchID: target.BatchID, sample: targetSamples[1].Barcode},
				{batchID: other.BatchID, sample: otherSamples[1].Barcode},
			} {
				receipts, receiveErr := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
					SourceEventID: "germination-" + seeded.batchID,
					SampleBarcode: seeded.sample,
					TestCode:      "germination",
					ReplicateNo:   1,
					AttemptNo:     1,
					Value:         91,
					Unit:          "%",
				}})
				if receiveErr != nil || len(receipts) != 1 || receipts[0].Status != domain.InstrumentEventAccepted {
					t.Fatalf("seed result receipts=%#v err=%v", receipts, receiveErr)
				}
			}

			if tt.queryBatch != "" {
				batchID := target.BatchID
				if tt.queryBatch == "other" {
					batchID = other.BatchID
				}
				req := httptest.NewRequest(http.MethodGet, "/v1/batches/"+batchID, nil)
				res := httptest.NewRecorder()
				server.Routes().ServeHTTP(res, req)
				if res.Code != http.StatusOK {
					t.Fatalf("GET summary status=%d body=%s", res.Code, res.Body.String())
				}
				var summary domain.BatchSummary
				if err := json.Unmarshal(res.Body.Bytes(), &summary); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(summary.CompleteTests, []string{"germination"}) ||
					!reflect.DeepEqual(summary.MissingTests, []string{"moisture", "purity"}) {
					t.Fatalf("summary tests are not deterministically sorted: complete=%v missing=%v", summary.CompleteTests, summary.MissingTests)
				}
			}

			receipts, err := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
				SourceEventID: "recoverable-" + target.BatchID,
				SampleBarcode: targetSamples[1].Barcode,
				TestCode:      "purity",
				ReplicateNo:   1,
				AttemptNo:     1,
				Value:         97,
				Unit:          "%",
				QualityFlag:   domain.QualityRecoverable,
			}})
			if err != nil || len(receipts) != 1 || receipts[0].Status != domain.InstrumentEventAccepted {
				t.Fatalf("recoverable result receipts=%#v err=%v", receipts, err)
			}

			batch, ok, err := repo.FindBatch(ctx, target.BatchID)
			if err != nil || !ok {
				t.Fatalf("find target batch ok=%v err=%v", ok, err)
			}
			if batch.Status != domain.StatusTesting || batch.Revision != 3 {
				t.Fatalf("summary query changed later decision: status=%s revision=%d", batch.Status, batch.Revision)
			}

			events, err := svc.Events(ctx, target.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 2 ||
				events[0].FromStatus != domain.StatusAccepted || events[0].ToStatus != domain.StatusSplitPending ||
				events[1].FromStatus != domain.StatusSplitPending || events[1].ToStatus != domain.StatusTesting {
				t.Fatalf("summary query changed later domain events: %#v", events)
			}

			allOutbox, err := repo.Outbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var targetOutbox []domain.OutboxRecord
			for _, record := range allOutbox {
				if record.BatchID == target.BatchID {
					targetOutbox = append(targetOutbox, record)
				}
			}
			if len(targetOutbox) != 2 ||
				targetOutbox[0].EventSequence != 1 || targetOutbox[0].Notification != string(domain.StatusSplitPending) ||
				targetOutbox[1].EventSequence != 2 || targetOutbox[1].Notification != string(domain.StatusTesting) {
				t.Fatalf("summary query changed later outbox: %#v", targetOutbox)
			}
		})
	}
}
