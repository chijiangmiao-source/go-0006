package publictests

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_SQLiteEventIntegrityGuardsRecoveryAndReadiness(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*domain.DomainEvent)
		corrupt bool
	}{
		{name: "untampered restart", mutate: func(*domain.DomainEvent) {}},
		{name: "event identifier", corrupt: true, mutate: func(event *domain.DomainEvent) {
			event.ID = "forged-event-id"
		}},
		{name: "event source", corrupt: true, mutate: func(event *domain.DomainEvent) {
			event.Source = "forged-source"
		}},
		{name: "occurrence time", corrupt: true, mutate: func(event *domain.DomainEvent) {
			event.OccurredAt = event.OccurredAt.Add(24 * time.Hour)
		}},
		{name: "other protected payload", corrupt: true, mutate: func(event *domain.DomainEvent) {
			event.Type = "batch.forged"
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "state.db")
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 16, 0, 0, 123, time.UTC))
			repo, err := store.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			first, err := repo.AppendDomainEvent(ctx, domain.DomainEvent{
				ID: "event-1", BatchID: "batch-1", Type: "batch.accepted",
				FromStatus: domain.StatusAccepted, ToStatus: domain.StatusSplitPending,
				RuleHash: "rules-v1", TriggerID: "submission-1", Source: "api",
				OccurredAt: clock.Now(),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repo.AppendDomainEvent(ctx, domain.DomainEvent{
				ID: "event-2", BatchID: "batch-1", Type: "batch.testing",
				FromStatus: domain.StatusSplitPending, ToStatus: domain.StatusTesting,
				RuleHash: "rules-v1", TriggerID: "sampling-1", Source: "worker",
				OccurredAt: clock.Now().Add(time.Minute),
			}); err != nil {
				t.Fatal(err)
			}

			server, err := api.NewServerWithRepository(ctx, clock, store.NewSequenceIDs(), repo, nil)
			if err != nil {
				t.Fatalf("legal event chain rejected before tampering: %v", err)
			}

			raw, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			var payload []byte
			if err := raw.QueryRowContext(ctx,
				`select payload from domain_events where batch_id = ? and sequence = ?`,
				first.BatchID, first.Sequence).Scan(&payload); err != nil {
				t.Fatal(err)
			}
			var persisted domain.DomainEvent
			if err := json.Unmarshal(payload, &persisted); err != nil {
				t.Fatal(err)
			}
			tt.mutate(&persisted)
			payload, err = json.Marshal(persisted)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := raw.ExecContext(ctx,
				`update domain_events set payload = ? where batch_id = ? and sequence = ?`,
				payload, first.BatchID, first.Sequence); err != nil {
				t.Fatal(err)
			}
			if err := raw.Close(); err != nil {
				t.Fatal(err)
			}

			ready := httptest.NewRecorder()
			server.Routes().ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
			wantReadyStatus := http.StatusOK
			if tt.corrupt {
				wantReadyStatus = http.StatusServiceUnavailable
			}
			if ready.Code != wantReadyStatus {
				t.Errorf("GET /readyz status = %d, want %d; body=%s", ready.Code, wantReadyStatus, ready.Body.String())
			}

			if err := repo.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := store.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			_, recoveryErr := app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: reopened})
			if tt.corrupt && recoveryErr == nil {
				t.Error("startup recovery succeeded after immutable event payload was changed")
			}
			if !tt.corrupt && recoveryErr != nil {
				t.Fatalf("untampered SQLite restart failed: %v", recoveryErr)
			}
		})
	}
}
