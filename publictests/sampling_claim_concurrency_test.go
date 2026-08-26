package publictests

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/store"
)

type synchronizedClaimRepository struct {
	store.Repository

	mu      sync.Mutex
	enabled bool
	waiting int
	release chan struct{}
}

func (r *synchronizedClaimRepository) FindSamplingTask(ctx context.Context, id string) (domain.SamplingTask, bool, error) {
	task, ok, err := r.Repository.FindSamplingTask(ctx, id)
	if err != nil || !ok {
		return task, ok, err
	}

	r.mu.Lock()
	if !r.enabled {
		r.mu.Unlock()
		return task, ok, err
	}
	r.waiting++
	if r.waiting == 2 {
		close(r.release)
	}
	release := r.release
	r.mu.Unlock()
	<-release
	return task, ok, err
}

func TestModel_ConcurrentSamplingClaimHonorsActiveLease(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 9, 0, 0, 0, time.UTC))
	memory := store.NewMemory()
	task := domain.SamplingTask{
		ID:       "sampling-task-race",
		BatchID:  "batch-race",
		Status:   domain.SamplingTaskOpen,
		Revision: 7,
	}
	if err := memory.SaveSamplingTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	repo := &synchronizedClaimRepository{
		Repository: memory,
		release:    make(chan struct{}),
	}
	server, err := api.NewServerWithRepository(ctx, clock, store.NewSequenceIDs(), repo, nil)
	if err != nil {
		t.Fatal(err)
	}
	repo.mu.Lock()
	repo.enabled = true
	repo.mu.Unlock()

	type claimResult struct {
		holder string
		code   int
		task   domain.SamplingTask
	}
	results := make(chan claimResult, 2)
	start := make(chan struct{})
	var callers sync.WaitGroup
	for _, holder := range []string{"station-a", "station-b"} {
		callers.Add(1)
		go func(holder string) {
			defer callers.Done()
			<-start
			req := httptest.NewRequest(http.MethodPost, "/v1/sampling/tasks/"+task.ID+"/claims", nil)
			req.Header.Set("Worker-ID", holder)
			res := httptest.NewRecorder()
			server.Routes().ServeHTTP(res, req)
			var responseTask domain.SamplingTask
			if err := json.Unmarshal(res.Body.Bytes(), &responseTask); err != nil {
				t.Errorf("decode %s response: %v (body=%s)", holder, err, res.Body.String())
			}
			results <- claimResult{holder: holder, code: res.Code, task: responseTask}
		}(holder)
	}
	close(start)
	callers.Wait()
	close(results)

	byStatus := make(map[int][]claimResult)
	for result := range results {
		byStatus[result.code] = append(byStatus[result.code], result)
	}

	tests := []struct {
		name  string
		check func(t *testing.T)
	}{
		{
			name: "only one holder acquires the lease",
			check: func(t *testing.T) {
				if got := len(byStatus[http.StatusOK]); got != 1 {
					t.Fatalf("successful claims = %d, want 1; responses=%#v", got, byStatus)
				}
			},
		},
		{
			name: "the competing holder receives a lease conflict",
			check: func(t *testing.T) {
				if got := len(byStatus[http.StatusConflict]); got != 1 {
					t.Fatalf("conflicting claims = %d, want 1; responses=%#v", got, byStatus)
				}
			},
		},
		{
			name: "the conflict reports the current task version",
			check: func(t *testing.T) {
				if len(byStatus[http.StatusOK]) != 1 || len(byStatus[http.StatusConflict]) != 1 {
					t.Skip("status assertions report the claim outcome mismatch")
				}
				winner := byStatus[http.StatusOK][0]
				conflict := byStatus[http.StatusConflict][0]
				if conflict.holder == winner.holder {
					t.Fatalf("conflict returned to lease holder %q", winner.holder)
				}
				if conflict.task.ID != task.ID || conflict.task.Revision != winner.task.Revision || conflict.task.LeaseHolder != winner.holder {
					t.Fatalf("conflict task = %#v, want current successful lease %#v", conflict.task, winner.task)
				}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, test.check)
	}
}
