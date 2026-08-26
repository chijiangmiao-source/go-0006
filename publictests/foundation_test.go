package publictests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/handling"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/notify"
	"seed-lot-release-lineage/internal/rules"
	"seed-lot-release-lineage/internal/sampling"
	"seed-lot-release-lineage/internal/store"
)

func TestRuleVersionEffectiveBoundary(t *testing.T) {
	base := time.Date(2026, 8, 26, 0, 0, 0, 0, time.UTC)
	engine, err := rules.NewEngine([]domain.RuleSet{
		{Version: "v1", EffectiveAt: base.Add(-time.Hour), Published: true, ContentHash: "old"},
		{Version: "v2", EffectiveAt: base, Published: true, ContentHash: "new"},
	})
	if err != nil {
		t.Fatal(err)
	}
	before, ok := engine.SelectRuleSet(base.Add(-time.Nanosecond))
	if !ok || before.Version != "v1" {
		t.Fatalf("before boundary selected %#v, ok=%v", before, ok)
	}
	exact, ok := engine.SelectRuleSet(base)
	if !ok || exact.Version != "v2" {
		t.Fatalf("exact boundary selected %#v, ok=%v", exact, ok)
	}
	after, ok := engine.SelectRuleSet(base.Add(time.Nanosecond))
	if !ok || after.Version != "v2" {
		t.Fatalf("after boundary selected %#v, ok=%v", after, ok)
	}
}

func TestRuleEvaluationTerminalOutcomes(t *testing.T) {
	now := time.Date(2026, 8, 26, 0, 0, 0, 0, time.UTC)
	ruleSet := api.DefaultRuleSet(now)
	engine, err := rules.NewEngine([]domain.RuleSet{ruleSet})
	if err != nil {
		t.Fatal(err)
	}
	batch := domain.Batch{ID: "batch-1", Status: domain.StatusTesting, RuleVersion: ruleSet.Version, RuleHash: ruleSet.ContentHash}
	pass := []domain.NormalizedResult{
		result("batch-1", "S1", "purity", 99, domain.ContaminationNone),
		result("batch-1", "S1", "germination", 90, domain.ContaminationNone),
		result("batch-1", "S1", "moisture", 10, domain.ContaminationNone),
	}
	decision, err := engine.Evaluate(batch, pass)
	if err != nil {
		t.Fatal(err)
	}
	if decision.ToStatus != domain.StatusReleased {
		t.Fatalf("expected RELEASED, got %s", decision.ToStatus)
	}
	fail := append([]domain.NormalizedResult(nil), pass...)
	fail[0].Value = 80
	decision, err = engine.Evaluate(batch, fail)
	if err != nil {
		t.Fatal(err)
	}
	if decision.ToStatus != domain.StatusReturned {
		t.Fatalf("expected RETURNED, got %s", decision.ToStatus)
	}
	contaminated := append([]domain.NormalizedResult(nil), pass...)
	contaminated[1].ContaminationLevel = domain.ContaminationConfirmed
	decision, err = engine.Evaluate(batch, contaminated)
	if err != nil {
		t.Fatal(err)
	}
	if decision.ToStatus != domain.StatusQuarantined || !decision.ContaminationHit {
		t.Fatalf("expected contamination quarantine, got %#v", decision)
	}
}

func TestSamplingCompletionIsDeterministicAndIdempotent(t *testing.T) {
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 1, 0, 0, 0, time.UTC))
	queue := sampling.NewQueue(clock)
	batch := domain.Batch{ID: "batch-1", InitialSamplingTask: "task-1"}
	queue.CreateInitialTask(batch, "root-1")
	if _, err := queue.Claim(context.Background(), "task-1", "worker-a", time.Minute); err != nil {
		t.Fatal(err)
	}
	first, err := queue.Complete(context.Background(), "task-1", "complete-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := queue.Complete(context.Background(), "task-1", "complete-1")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 4 || len(second) != 4 || first[0].Barcode != second[0].Barcode {
		t.Fatalf("completion not deterministic: first=%#v second=%#v", first, second)
	}
	if _, err := queue.Complete(context.Background(), "task-1", "complete-2"); !errors.Is(err, sampling.ErrCompletionConflict) {
		t.Fatalf("expected completion conflict, got %v", err)
	}
}

func TestInstrumentPendingDuplicateAndNaturalKeyConflict(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 2, 0, 0, 0, time.UTC))
	mem := store.NewMemory()
	normalizer := instrument.NewNormalizer(clock)
	ruleSet := api.DefaultRuleSet(clock.Now())
	pending := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{{
		SourceEventID: "evt-pending", SampleBarcode: "missing", TestCode: "purity", Value: 99, Unit: "%",
		PayloadFingerprint: "pending",
	}})
	if pending[0].Status != domain.InstrumentEventPendingAssociation {
		t.Fatalf("expected pending association, got %#v", pending[0])
	}
	sample := domain.Sample{Barcode: "sample-1", BatchID: "batch-1", AttemptNo: 1, Valid: true}
	if err := mem.SaveSample(ctx, sample); err != nil {
		t.Fatal(err)
	}
	accepted := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{{
		SourceEventID: "evt-1", SampleBarcode: sample.Barcode, TestCode: "purity", ReplicateNo: 1, Value: 99.1234, Unit: "%",
		PayloadFingerprint: "same",
	}})
	if accepted[0].Status != domain.InstrumentEventAccepted || accepted[0].Result.Value != 99.123 {
		t.Fatalf("expected accepted normalized result, got %#v", accepted[0])
	}
	duplicate := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{{
		SourceEventID: "evt-1", SampleBarcode: sample.Barcode, TestCode: "purity", ReplicateNo: 1, Value: 99.1234, Unit: "%",
		PayloadFingerprint: "same",
	}})
	if duplicate[0].Status != domain.InstrumentEventDuplicate {
		t.Fatalf("expected duplicate source event, got %#v", duplicate[0])
	}
	conflict := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{{
		SourceEventID: "evt-2", SampleBarcode: sample.Barcode, TestCode: "purity", ReplicateNo: 1, Value: 98, Unit: "%",
		PayloadFingerprint: "different",
	}})
	if conflict[0].Status != domain.InstrumentEventConflict {
		t.Fatalf("expected natural key conflict, got %#v", conflict[0])
	}
}

func TestHandlingRetestAndUnlockPreconditions(t *testing.T) {
	manager := handling.NewManager(store.NewSequenceIDs())
	batch := domain.Batch{ID: "batch-1", Status: domain.StatusRetestPending, Revision: 7}
	source := result("batch-1", "sample-1", "purity", 97, domain.ContaminationNone)
	source.AttemptNo = 1
	retestCase, derived, err := manager.NewRetestCase(batch, "critical purity", source, 1)
	if err != nil {
		t.Fatal(err)
	}
	if retestCase.DerivedSampleBarcode != derived.Barcode || derived.AttemptNo != 2 {
		t.Fatalf("unexpected retest lineage: case=%#v sample=%#v", retestCase, derived)
	}
	quarantined := domain.Batch{ID: "batch-1", Status: domain.StatusQuarantined, Revision: 7}
	quarantine := domain.QuarantineCase{BatchID: "batch-1", RequiredRevision: 7}
	err = manager.ValidateUnlock(quarantined, quarantine, 6, "disposed", []domain.NormalizedResult{source})
	if !errors.Is(err, handling.ErrRevisionConflict) {
		t.Fatalf("expected revision conflict, got %v", err)
	}
	err = manager.ValidateUnlock(quarantined, quarantine, 7, "disposed", []domain.NormalizedResult{source})
	if err != nil {
		t.Fatalf("expected valid unlock preconditions, got %v", err)
	}
}

func TestEventHashChainAndOutboxIdempotency(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 3, 0, 0, 0, time.UTC))
	mem := store.NewMemory()
	first, err := mem.AppendDomainEvent(ctx, domain.DomainEvent{BatchID: "batch-1", Type: "batch.accepted", FromStatus: domain.StatusAccepted, ToStatus: domain.StatusSplitPending, RuleHash: "hash", TriggerID: "submit"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := mem.AppendDomainEvent(ctx, domain.DomainEvent{BatchID: "batch-1", Type: "batch.testing", FromStatus: domain.StatusSplitPending, ToStatus: domain.StatusTesting, RuleHash: "hash", TriggerID: "complete"})
	if err != nil {
		t.Fatal(err)
	}
	if second.PreviousHash != first.Hash {
		t.Fatalf("hash chain not linked: first=%s second.previous=%s", first.Hash, second.PreviousHash)
	}
	if err := mem.VerifyEventChain(ctx); err != nil {
		t.Fatal(err)
	}
	outbox := notify.NewService(clock).NewRecord("batch-1", second.Sequence, "release")
	if outbox.IdempotencyKey != "batch-1:000002:release" {
		t.Fatalf("unexpected idempotency key %q", outbox.IdempotencyKey)
	}
}

func TestHTTPEntryPointCreatesBatchAndReadiness(t *testing.T) {
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 4, 0, 0, 0, time.UTC))
	server := api.NewServer(clock, store.NewSequenceIDs(), nil)
	body, _ := json.Marshal(map[string]any{
		"source_lot_id": "lot-1",
		"material_id":   "mat-1",
		"material_type": "corn",
		"test_plan": []map[string]any{
			{"test_code": "purity", "replicate_no": 1, "attempt_no": 1},
		},
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/batches", bytes.NewReader(body))
	req.Header.Set("Idempotency-Key", "submit-1")
	res := httptest.NewRecorder()
	server.Routes().ServeHTTP(res, req)
	if res.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d body=%s", res.Code, res.Body.String())
	}
	var created struct {
		BatchID string `json:"batch_id"`
		Status  string `json:"status"`
	}
	if err := json.Unmarshal(res.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.BatchID == "" || created.Status != string(domain.StatusSplitPending) {
		t.Fatalf("unexpected create response %#v", created)
	}
	readyReq := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	readyRes := httptest.NewRecorder()
	server.Routes().ServeHTTP(readyRes, readyReq)
	if readyRes.Code != http.StatusOK {
		t.Fatalf("expected ready, got %d body=%s", readyRes.Code, readyRes.Body.String())
	}
}

func result(batchID, sample, test string, value float64, contamination domain.ContaminationLevel) domain.NormalizedResult {
	return domain.NormalizedResult{
		BatchID:            batchID,
		SampleBarcode:      sample,
		TestCode:           test,
		ReplicateNo:        1,
		AttemptNo:          1,
		Value:              value,
		Unit:               "%",
		QualityFlag:        domain.QualityOK,
		ContaminationLevel: contamination,
		NaturalKey:         sample + "|" + test,
		SourceEventID:      "evt-" + test,
	}
}
