package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/rules"
	"seed-lot-release-lineage/internal/store"
)

type Server struct {
	clock   domain.Clock
	ids     domain.IDGenerator
	repo    store.Repository
	service *app.Service
	rules   *rules.Engine
}

func NewServer(clock domain.Clock, ids domain.IDGenerator, engine *rules.Engine) *Server {
	srv, err := NewServerWithRepository(context.Background(), clock, ids, store.NewMemory(), engine)
	if err != nil {
		panic(err)
	}
	return srv
}

func NewServerWithRepository(ctx context.Context, clock domain.Clock, ids domain.IDGenerator, repo store.Repository, engine *rules.Engine) (*Server, error) {
	if clock == nil {
		clock = realClock{}
	}
	if ids == nil {
		ids = store.NewSequenceIDs()
	}
	if engine == nil {
		engine, _ = rules.NewEngine([]domain.RuleSet{app.DefaultRuleSet(clock.Now())})
	}
	if repo == nil {
		repo = store.NewMemory()
	}
	service, err := app.New(ctx, app.Options{Clock: clock, IDs: ids, Repo: repo, Rules: engine})
	if err != nil {
		return nil, err
	}
	return &Server{clock: clock, ids: ids, repo: repo, service: service, rules: engine}, nil
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("POST /v1/batches", s.createBatch)
	mux.HandleFunc("GET /v1/batches/{batch_id}", s.getBatch)
	mux.HandleFunc("GET /v1/batches/{batch_id}/lineage", s.getLineage)
	mux.HandleFunc("POST /v1/sampling/tasks/{task_id}/claims", s.claimSamplingTask)
	mux.HandleFunc("POST /v1/sampling/tasks/{task_id}/complete", s.completeSamplingTask)
	mux.HandleFunc("POST /v1/instrument-events", s.receiveInstrumentEvents)
	mux.HandleFunc("POST /v1/instrument-events/{event_id}/corrections", s.acceptCorrection)
	mux.HandleFunc("POST /v1/quarantines/{batch_id}/unlock", s.unlockQuarantine)
	return mux
}

type batchRequest struct {
	SourceLotID  string                 `json:"source_lot_id"`
	MaterialID   string                 `json:"material_id"`
	MaterialType string                 `json:"material_type"`
	HarvestAt    time.Time              `json:"harvest_at"`
	Treatments   []domain.TreatmentStep `json:"treatments"`
	TestPlan     []domain.TestPlanItem  `json:"test_plan"`
}

type batchResponse struct {
	BatchID             string             `json:"batch_id"`
	RuleVersion         string             `json:"rule_version"`
	Revision            uint64             `json:"revision"`
	InitialSamplingTask string             `json:"initial_sampling_task"`
	Status              domain.BatchStatus `json:"status"`
}

func (s *Server) createBatch(w http.ResponseWriter, r *http.Request) {
	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		writeError(w, http.StatusBadRequest, "missing_idempotency_key")
		return
	}
	var req batchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return
	}
	if req.SourceLotID == "" || req.MaterialID == "" || len(req.TestPlan) == 0 {
		writeError(w, http.StatusBadRequest, "missing_required_field")
		return
	}
	now := s.clock.Now().UTC()
	created, problems, err := s.service.SubmitBatch(r.Context(), app.BatchSubmission{
		IdempotencyKey: idempotencyKey,
		Source:         domain.SourceInfo{SourceLotID: req.SourceLotID, MaterialID: req.MaterialID, HarvestAt: req.HarvestAt},
		MaterialType:   req.MaterialType,
		Treatments:     req.Treatments,
		TestPlan:       req.TestPlan,
	})
	_ = now
	if errors.Is(err, app.ErrInvalidSubmission) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_batch", "problems": problems})
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "batch_store_failed")
		return
	}
	writeJSON(w, http.StatusCreated, batchResponse{
		BatchID:             created.BatchID,
		RuleVersion:         created.RuleVersion,
		Revision:            created.Revision,
		InitialSamplingTask: created.InitialSamplingTask,
		Status:              created.Status,
	})
}

func (s *Server) getBatch(w http.ResponseWriter, r *http.Request) {
	summary, ok, err := s.service.BatchSummary(r.Context(), r.PathValue("batch_id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "batch_lookup_failed")
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "batch_not_found")
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) getLineage(w http.ResponseWriter, r *http.Request) {
	lineage, ok, err := s.service.Lineage(r.Context(), r.PathValue("batch_id"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "lineage_lookup_failed")
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "batch_not_found")
		return
	}
	writeJSON(w, http.StatusOK, lineage)
}

func (s *Server) claimSamplingTask(w http.ResponseWriter, r *http.Request) {
	holder := strings.TrimSpace(r.Header.Get("Worker-ID"))
	if holder == "" {
		holder = "anonymous"
	}
	task, err := s.service.ClaimSamplingTask(r.Context(), r.PathValue("task_id"), holder, 30*time.Second)
	if errors.Is(err, app.ErrSamplingLeaseTaken) {
		writeJSON(w, http.StatusConflict, task)
		return
	}
	if err != nil {
		writeError(w, http.StatusNotFound, "sampling_task_not_found")
		return
	}
	writeJSON(w, http.StatusOK, task)
}

func (s *Server) completeSamplingTask(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "missing_idempotency_key")
		return
	}
	samples, err := s.service.CompleteSamplingTask(r.Context(), r.PathValue("task_id"), key)
	if strings.Contains(errString(err), "idempotency conflict") {
		writeError(w, http.StatusConflict, "completion_conflict")
		return
	}
	if err != nil {
		writeError(w, http.StatusNotFound, "sampling_task_not_found")
		return
	}
	writeJSON(w, http.StatusOK, samples)
}

func (s *Server) receiveInstrumentEvents(w http.ResponseWriter, r *http.Request) {
	var events []instrument.RawEvent
	if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return
	}
	receipts, err := s.service.ReceiveInstrumentEvents(context.Background(), events)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "instrument_event_failed")
		return
	}
	writeJSON(w, http.StatusOK, receipts)
}

func (s *Server) acceptCorrection(w http.ResponseWriter, r *http.Request) {
	var event instrument.RawEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return
	}
	receipt, err := s.service.CorrectInstrumentEvent(r.Context(), r.PathValue("event_id"), event)
	if err != nil {
		writeError(w, http.StatusConflict, "correction_failed")
		return
	}
	writeJSON(w, http.StatusAccepted, receipt)
}

func (s *Server) unlockQuarantine(w http.ResponseWriter, r *http.Request) {
	var req app.UnlockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return
	}
	batch, err := s.service.UnlockQuarantine(r.Context(), r.PathValue("batch_id"), req)
	if err != nil {
		writeError(w, http.StatusConflict, "unlock_precondition_failed")
		return
	}
	writeJSON(w, http.StatusAccepted, batch)
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if err := s.service.Readiness(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "event_chain_invalid")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, code int, codeName string) {
	writeJSON(w, code, map[string]string{"error": codeName})
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().UTC()
}

func DefaultRuleSet(now time.Time) domain.RuleSet {
	return app.DefaultRuleSet(now)
}

var _ domain.BatchRepository = (*store.Memory)(nil)
var _ domain.EventStore = (*store.Memory)(nil)

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
