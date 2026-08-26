package publictests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/store"
)

type cancellationProbeRepository struct {
	store.Repository
	armed          atomic.Bool
	lookupEntered  chan context.Context
	cancelObserved chan struct{}
	releaseLookup  chan struct{}
}

func (r *cancellationProbeRepository) FindSample(ctx context.Context, barcode string) (domain.Sample, bool, error) {
	if r.armed.CompareAndSwap(true, false) {
		r.lookupEntered <- ctx
		select {
		case <-ctx.Done():
			close(r.cancelObserved)
			return domain.Sample{}, false, ctx.Err()
		case <-r.releaseLookup:
		}
	}
	return r.Repository.FindSample(ctx, barcode)
}

func TestModel_InstrumentRequestCancellation(t *testing.T) {
	tests := []struct {
		name   string
		cancel bool
	}{
		{name: "uncancelled request is accepted and advances the batch", cancel: false},
		{name: "cancelled request leaves no writes and the same source event can be retried", cancel: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 12, 0, 0, 0, time.UTC))
			memory := store.NewMemory()
			ruleSet := api.DefaultRuleSet(clock.Now())
			batch := domain.Batch{
				ID: "batch-cancellation", RuleVersion: ruleSet.Version, RuleHash: ruleSet.ContentHash,
				Status: domain.StatusTesting, Revision: 1,
			}
			if err := memory.SaveBatch(ctx, batch); err != nil {
				t.Fatal(err)
			}
			if err := memory.SaveSample(ctx, domain.Sample{
				Barcode: "sample-cancellation", BatchID: batch.ID, AttemptNo: 1, Valid: true,
			}); err != nil {
				t.Fatal(err)
			}

			probe := &cancellationProbeRepository{
				Repository: memory, lookupEntered: make(chan context.Context, 1), cancelObserved: make(chan struct{}),
				releaseLookup: make(chan struct{}),
			}
			server, err := api.NewServerWithRepository(ctx, clock, store.NewSequenceIDs(), probe, nil)
			if err != nil {
				t.Fatal(err)
			}
			raw := instrument.RawEvent{
				SourceEventID: "source-cancellation", SampleBarcode: "sample-cancellation",
				TestCode: "contamination", ReplicateNo: 1, AttemptNo: 1, Value: 1, Unit: "flag",
				ContaminationLevel: domain.ContaminationConfirmed,
			}
			body, err := json.Marshal([]instrument.RawEvent{raw})
			if err != nil {
				t.Fatal(err)
			}

			requestCtx, cancel := context.WithCancel(context.Background())
			request := httptest.NewRequest(http.MethodPost, "/v1/instrument-events", bytes.NewReader(body)).WithContext(requestCtx)
			response := httptest.NewRecorder()
			probe.armed.Store(true)
			done := make(chan struct{})
			go func() {
				server.Routes().ServeHTTP(response, request)
				close(done)
			}()
			var lookupContext context.Context
			select {
			case lookupContext = <-probe.lookupEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("instrument request did not reach sample lookup")
			}

			propagated := true
			if tt.cancel {
				cancel()
				propagated = lookupContext.Err() == context.Canceled
				if propagated {
					select {
					case <-probe.cancelObserved:
					case <-time.After(2 * time.Second):
						t.Fatal("repository did not stop after observing cancellation")
					}
				}
			}
			close(probe.releaseLookup)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("instrument request did not return")
			}
			cancel()

			if !tt.cancel {
				if response.Code != http.StatusOK {
					t.Fatalf("uncancelled request returned %d: %s", response.Code, response.Body.String())
				}
				var receipts []struct {
					Status domain.InstrumentEventStatus `json:"status"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &receipts); err != nil {
					t.Fatal(err)
				}
				if len(receipts) != 1 || receipts[0].Status != domain.InstrumentEventAccepted {
					t.Fatalf("uncancelled request receipt = %#v", receipts)
				}
				storedBatch, _, err := memory.FindBatch(ctx, batch.ID)
				if err != nil || storedBatch.Status != domain.StatusQuarantined {
					t.Fatalf("uncancelled request did not advance batch: batch=%#v err=%v", storedBatch, err)
				}
				return
			}

			if !propagated {
				t.Error("request cancellation was not observed by repository access")
			}
			if _, exists, err := memory.FindInstrumentEvent(ctx, raw.SourceEventID); err != nil || exists {
				t.Errorf("cancelled request persisted raw event: exists=%v err=%v", exists, err)
			}
			results, err := memory.ResultsForBatch(ctx, batch.ID)
			if err != nil || len(results) != 0 {
				t.Errorf("cancelled request persisted normalized results: results=%#v err=%v", results, err)
			}
			events, err := memory.EventsForBatch(ctx, batch.ID)
			if err != nil || len(events) != 0 {
				t.Errorf("cancelled request persisted status events: events=%#v err=%v", events, err)
			}
			outbox, err := memory.Outbox(ctx)
			if err != nil || len(outbox) != 0 {
				t.Errorf("cancelled request persisted outbox records: outbox=%#v err=%v", outbox, err)
			}
			storedBatch, _, err := memory.FindBatch(ctx, batch.ID)
			if err != nil || storedBatch.Status != domain.StatusTesting || storedBatch.Revision != batch.Revision {
				t.Errorf("cancelled request changed batch: batch=%#v err=%v", storedBatch, err)
			}

			retry := httptest.NewRequest(http.MethodPost, "/v1/instrument-events", bytes.NewReader(body))
			retryResponse := httptest.NewRecorder()
			server.Routes().ServeHTTP(retryResponse, retry)
			var retryReceipts []struct {
				Status domain.InstrumentEventStatus `json:"status"`
			}
			if err := json.Unmarshal(retryResponse.Body.Bytes(), &retryReceipts); err != nil {
				t.Fatal(err)
			}
			if retryResponse.Code != http.StatusOK || len(retryReceipts) != 1 || retryReceipts[0].Status != domain.InstrumentEventAccepted {
				t.Fatalf("retry after cancellation: code=%d receipts=%#v body=%s", retryResponse.Code, retryReceipts, retryResponse.Body.String())
			}
		})
	}
}
