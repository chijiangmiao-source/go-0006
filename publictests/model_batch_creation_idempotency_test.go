package publictests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_BatchCreationIdempotency(t *testing.T) {
	type state struct {
		batches int
		samples int
		tasks   int
		events  int
	}
	tests := []struct {
		name        string
		sqlite      bool
		restart     bool
		secondKey   string
		secondBody  string
		wantCode    int
		wantSame    bool
		wantNewData bool
	}{
		{
			name:       "same normalized request is replayed in process",
			secondKey:  "create-batch-1",
			secondBody: `{ "test_plan" : [ { "attempt_no" : 1, "replicate_no" : 1, "test_code" : "purity" } ], "material_type" : "corn", "harvest_at" : "2026-08-20T00:00:00Z", "material_id" : "material-1", "source_lot_id" : "lot-1" }`,
			wantCode:   http.StatusCreated,
			wantSame:   true,
		},
		{
			name:       "same normalized request is replayed after SQLite restart",
			sqlite:     true,
			restart:    true,
			secondKey:  "create-batch-1",
			secondBody: `{ "test_plan" : [ { "attempt_no" : 1, "replicate_no" : 1, "test_code" : "purity" } ], "material_type" : "corn", "harvest_at" : "2026-08-20T00:00:00Z", "material_id" : "material-1", "source_lot_id" : "lot-1" }`,
			wantCode:   http.StatusCreated,
			wantSame:   true,
		},
		{
			name:       "same key with different request conflicts in process",
			secondKey:  "create-batch-1",
			secondBody: `{"source_lot_id":"lot-2","material_id":"material-1","material_type":"corn","harvest_at":"2026-08-20T00:00:00Z","test_plan":[{"test_code":"purity","replicate_no":1,"attempt_no":1}]}`,
			wantCode:   http.StatusConflict,
		},
		{
			name:       "same key with different request conflicts after SQLite restart",
			sqlite:     true,
			restart:    true,
			secondKey:  "create-batch-1",
			secondBody: `{"source_lot_id":"lot-2","material_id":"material-1","material_type":"corn","harvest_at":"2026-08-20T00:00:00Z","test_plan":[{"test_code":"purity","replicate_no":1,"attempt_no":1}]}`,
			wantCode:   http.StatusConflict,
		},
		{
			name:        "different key creates another batch",
			secondKey:   "create-batch-2",
			secondBody:  `{"source_lot_id":"lot-1","material_id":"material-1","material_type":"corn","harvest_at":"2026-08-20T00:00:00Z","test_plan":[{"test_code":"purity","replicate_no":1,"attempt_no":1}]}`,
			wantCode:    http.StatusCreated,
			wantNewData: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 8, 0, 0, 0, time.UTC))
			ids := store.NewSequenceIDs()
			var repo store.Repository
			var sqliteRepo *store.SQLite
			var databasePath string
			if tt.sqlite {
				databasePath = filepath.Join(t.TempDir(), "idempotency.db")
				var err error
				sqliteRepo, err = store.OpenSQLite(ctx, databasePath)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = sqliteRepo.Close() })
				repo = sqliteRepo
			} else {
				repo = store.NewMemory()
			}

			server, err := api.NewServerWithRepository(ctx, clock, ids, repo, nil)
			if err != nil {
				t.Fatal(err)
			}
			post := func(handler http.Handler, key, body string) *httptest.ResponseRecorder {
				t.Helper()
				req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewBufferString(body))
				req.Header.Set("Idempotency-Key", key)
				res := httptest.NewRecorder()
				handler.ServeHTTP(res, req)
				return res
			}
			snapshot := func(repository store.Repository) state {
				t.Helper()
				tasks, err := repository.SamplingTasks(ctx)
				if err != nil {
					t.Fatal(err)
				}
				batchIDs := make(map[string]struct{})
				got := state{tasks: len(tasks)}
				for _, task := range tasks {
					batchIDs[task.BatchID] = struct{}{}
				}
				got.batches = len(batchIDs)
				for batchID := range batchIDs {
					samples, err := repository.SamplesForBatch(ctx, batchID)
					if err != nil {
						t.Fatal(err)
					}
					events, err := repository.EventsForBatch(ctx, batchID)
					if err != nil {
						t.Fatal(err)
					}
					got.samples += len(samples)
					got.events += len(events)
				}
				return got
			}

			firstBody := `{"source_lot_id":"lot-1","material_id":"material-1","material_type":"corn","harvest_at":"2026-08-20T00:00:00Z","test_plan":[{"test_code":"purity","replicate_no":1,"attempt_no":1}]}`
			first := post(server.Routes(), "create-batch-1", firstBody)
			if first.Code != http.StatusCreated {
				t.Fatalf("first creation: got status %d, body=%s", first.Code, first.Body.String())
			}
			var firstResult map[string]any
			if err := json.Unmarshal(first.Body.Bytes(), &firstResult); err != nil {
				t.Fatal(err)
			}
			before := snapshot(repo)

			if tt.restart {
				if err := sqliteRepo.Close(); err != nil {
					t.Fatal(err)
				}
				sqliteRepo, err = store.OpenSQLite(ctx, databasePath)
				if err != nil {
					t.Fatal(err)
				}
				repo = sqliteRepo
				server, err = api.NewServerWithRepository(ctx, clock, ids, repo, nil)
				if err != nil {
					t.Fatal(err)
				}
			}

			second := post(server.Routes(), tt.secondKey, tt.secondBody)
			if second.Code != tt.wantCode {
				t.Fatalf("retry: got status %d, want %d, body=%s", second.Code, tt.wantCode, second.Body.String())
			}
			after := snapshot(repo)
			if tt.wantNewData {
				if after != (state{batches: before.batches + 1, samples: before.samples + 1, tasks: before.tasks + 1, events: before.events + 1}) {
					t.Fatalf("different key did not create exactly one aggregate: before=%+v after=%+v", before, after)
				}
				var secondResult map[string]any
				if err := json.Unmarshal(second.Body.Bytes(), &secondResult); err != nil {
					t.Fatal(err)
				}
				if secondResult["batch_id"] == firstResult["batch_id"] || secondResult["initial_sampling_task"] == firstResult["initial_sampling_task"] {
					t.Fatalf("different key reused creation result: first=%v second=%v", firstResult, secondResult)
				}
				return
			}
			if after != before {
				t.Fatalf("retry changed persisted aggregates: before=%+v after=%+v", before, after)
			}
			if tt.wantSame {
				var secondResult map[string]any
				if err := json.Unmarshal(second.Body.Bytes(), &secondResult); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(secondResult, firstResult) {
					t.Fatalf("retry did not return original creation result: first=%v second=%v", firstResult, secondResult)
				}
			}
		})
	}
}
