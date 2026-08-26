package publictests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_BatchCreationRevisionReflectsSynchronousState(t *testing.T) {
	tests := []struct {
		name           string
		idempotencyKey string
	}{
		{name: "create response is the optimistic lock baseline", idempotencyKey: "create-revision-baseline"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 9, 0, 0, 0, time.UTC))
			repo := store.NewMemory()
			server, err := api.NewServerWithRepository(ctx, clock, store.NewSequenceIDs(), repo, nil)
			if err != nil {
				t.Fatal(err)
			}
			handler := server.Routes()
			body, err := json.Marshal(map[string]any{
				"source_lot_id": "lot-revision",
				"material_id":   "material-revision",
				"material_type": "corn",
				"harvest_at":    "2026-08-20T00:00:00Z",
				"test_plan": []map[string]any{
					{"test_code": "purity", "replicate_no": 1, "attempt_no": 1},
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			createReq := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
			createReq.Header.Set("Idempotency-Key", tt.idempotencyKey)
			createRes := httptest.NewRecorder()
			handler.ServeHTTP(createRes, createReq)
			if createRes.Code != http.StatusCreated {
				t.Fatalf("POST /v1/batches status = %d, want %d; body=%s", createRes.Code, http.StatusCreated, createRes.Body.String())
			}
			var created struct {
				BatchID             string             `json:"batch_id"`
				Revision            uint64             `json:"revision"`
				InitialSamplingTask string             `json:"initial_sampling_task"`
				Status              domain.BatchStatus `json:"status"`
			}
			if err := json.Unmarshal(createRes.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}

			getReq := httptest.NewRequest(http.MethodGet, "/v1/batches/"+created.BatchID, nil)
			getRes := httptest.NewRecorder()
			handler.ServeHTTP(getRes, getReq)
			if getRes.Code != http.StatusOK {
				t.Fatalf("GET /v1/batches/{batch_id} status = %d, want %d; body=%s", getRes.Code, http.StatusOK, getRes.Body.String())
			}
			var current domain.BatchSummary
			if err := json.Unmarshal(getRes.Body.Bytes(), &current); err != nil {
				t.Fatal(err)
			}
			if created.Revision != current.Revision {
				t.Fatalf("create revision = %d, immediate GET revision = %d; create response is not a usable expected_revision baseline", created.Revision, current.Revision)
			}
			if created.Status != domain.StatusSplitPending || current.Status != domain.StatusSplitPending {
				t.Fatalf("statuses after create = (%s, %s), want both %s", created.Status, current.Status, domain.StatusSplitPending)
			}
			if created.InitialSamplingTask == "" || current.InitialTaskID != created.InitialSamplingTask {
				t.Fatalf("initial sampling task create=%q GET=%q", created.InitialSamplingTask, current.InitialTaskID)
			}

			events, err := repo.EventsForBatch(ctx, created.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 || events[0].Type != "batch.accepted" || events[0].Hash == "" {
				t.Fatalf("batch.accepted event/hash not synchronously generated: %#v", events)
			}
			if err := repo.VerifyEventChain(ctx); err != nil {
				t.Fatalf("event hash chain invalid after creation: %v", err)
			}
			samples, err := repo.SamplesForBatch(ctx, created.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			if len(samples) != 1 || samples[0].Purpose != domain.SampleRoot || !samples[0].Valid {
				t.Fatalf("initial root sample not synchronously generated: %#v", samples)
			}
			task, ok, err := repo.FindSamplingTask(ctx, created.InitialSamplingTask)
			if err != nil {
				t.Fatal(err)
			}
			if !ok || task.BatchID != created.BatchID || task.Status != domain.SamplingTaskOpen {
				t.Fatalf("initial sampling task not synchronously generated: ok=%v task=%#v", ok, task)
			}
		})
	}
}
