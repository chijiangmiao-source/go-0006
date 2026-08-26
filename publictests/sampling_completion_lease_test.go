package publictests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_SamplingCompletionRequiresActiveLease(t *testing.T) {
	tests := []struct {
		name           string
		claimHolder    string
		completeHolder string
		expireLease    bool
		wantStatus     int
		wantCompleted  bool
	}{
		{
			name:           "open task was never claimed",
			completeHolder: "station-a",
			wantStatus:     http.StatusConflict,
		},
		{
			name:           "task is held by another station",
			claimHolder:    "station-a",
			completeHolder: "station-b",
			wantStatus:     http.StatusConflict,
		},
		{
			name:           "holder lease has expired",
			claimHolder:    "station-a",
			completeHolder: "station-a",
			expireLease:    true,
			wantStatus:     http.StatusConflict,
		},
		{
			name:           "active holder completes idempotently",
			claimHolder:    "station-a",
			completeHolder: "station-a",
			wantStatus:     http.StatusOK,
			wantCompleted:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 10, 0, 0, 0, time.UTC))
			repo := store.NewMemory()
			server, err := api.NewServerWithRepository(ctx, clock, store.NewSequenceIDs(), repo, nil)
			if err != nil {
				t.Fatal(err)
			}
			handler := server.Routes()
			batchID, taskID := createLeaseTestBatch(t, handler)

			if tt.claimHolder != "" {
				res := samplingLeaseRequest(handler, http.MethodPost, "/v1/sampling/tasks/"+taskID+"/claims", tt.claimHolder, "")
				if res.Code != http.StatusOK {
					t.Fatalf("claim status=%d body=%s", res.Code, res.Body.String())
				}
			}
			if tt.expireLease {
				clock.Advance(31 * time.Second)
			}

			beforeTask, ok, err := repo.FindSamplingTask(ctx, taskID)
			if err != nil || !ok {
				t.Fatalf("task lookup before completion: ok=%v err=%v", ok, err)
			}
			beforeBatch, ok, err := repo.FindBatch(ctx, batchID)
			if err != nil || !ok {
				t.Fatalf("batch lookup before completion: ok=%v err=%v", ok, err)
			}
			beforeSamples, err := repo.SamplesForBatch(ctx, batchID)
			if err != nil {
				t.Fatal(err)
			}
			beforeEvents, err := repo.EventsForBatch(ctx, batchID)
			if err != nil {
				t.Fatal(err)
			}

			res := samplingLeaseRequest(handler, http.MethodPost, "/v1/sampling/tasks/"+taskID+"/complete", tt.completeHolder, "completion-1")
			if res.Code != tt.wantStatus {
				t.Errorf("completion status=%d, want %d; body=%s", res.Code, tt.wantStatus, res.Body.String())
			}

			afterTask, _, _ := repo.FindSamplingTask(ctx, taskID)
			afterBatch, _, _ := repo.FindBatch(ctx, batchID)
			afterSamples, _ := repo.SamplesForBatch(ctx, batchID)
			afterEvents, _ := repo.EventsForBatch(ctx, batchID)
			if !tt.wantCompleted {
				if !reflect.DeepEqual(afterTask, beforeTask) {
					t.Errorf("rejected completion changed task: before=%#v after=%#v", beforeTask, afterTask)
				}
				if !reflect.DeepEqual(afterBatch, beforeBatch) {
					t.Errorf("rejected completion changed batch: before=%#v after=%#v", beforeBatch, afterBatch)
				}
				if !reflect.DeepEqual(afterSamples, beforeSamples) {
					t.Errorf("rejected completion changed samples: before=%#v after=%#v", beforeSamples, afterSamples)
				}
				if !reflect.DeepEqual(afterEvents, beforeEvents) {
					t.Errorf("rejected completion changed events: before=%#v after=%#v", beforeEvents, afterEvents)
				}
				return
			}

			var first []domain.Sample
			if err := json.Unmarshal(res.Body.Bytes(), &first); err != nil {
				t.Fatalf("decode completed samples: %v", err)
			}
			if len(first) != 4 || afterTask.Status != domain.SamplingTaskCompleted || afterBatch.Status != domain.StatusTesting {
				t.Fatalf("valid completion did not preserve batch flow: samples=%d task=%s batch=%s", len(first), afterTask.Status, afterBatch.Status)
			}

			retry := samplingLeaseRequest(handler, http.MethodPost, "/v1/sampling/tasks/"+taskID+"/complete", tt.completeHolder, "completion-1")
			if retry.Code != http.StatusOK {
				t.Fatalf("same-key retry status=%d body=%s", retry.Code, retry.Body.String())
			}
			var retried []domain.Sample
			if err := json.Unmarshal(retry.Body.Bytes(), &retried); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(retried, first) {
				t.Errorf("same-key retry returned different samples: first=%#v retry=%#v", first, retried)
			}
			conflict := samplingLeaseRequest(handler, http.MethodPost, "/v1/sampling/tasks/"+taskID+"/complete", tt.completeHolder, "completion-2")
			if conflict.Code != http.StatusConflict {
				t.Errorf("different-key retry status=%d, want %d; body=%s", conflict.Code, http.StatusConflict, conflict.Body.String())
			}
		})
	}
}

func createLeaseTestBatch(t *testing.T, handler http.Handler) (string, string) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"source_lot_id": "lot-lease",
		"material_id":   "material-lease",
		"material_type": "corn",
		"test_plan": []map[string]any{
			{"test_code": "purity", "replicate_no": 1, "attempt_no": 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", "submit-lease")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusCreated {
		t.Fatalf("create status=%d body=%s", res.Code, res.Body.String())
	}
	var created struct {
		BatchID             string `json:"batch_id"`
		InitialSamplingTask string `json:"initial_sampling_task"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	return created.BatchID, created.InitialSamplingTask
}

func samplingLeaseRequest(handler http.Handler, method, path, worker, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Worker-ID", worker)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	return res
}
