package publictests

import (
	"context"
	"sync"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/api"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/store"
)

func TestOutOfOrderResultAssociatesAfterSampleExists(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 9, 0, 0, 0, time.UTC))
	mem := store.NewMemory()
	normalizer := instrument.NewNormalizer(clock)
	ruleSet := api.DefaultRuleSet(clock.Now())
	raw := instrument.RawEvent{SourceEventID: "early", SampleBarcode: "sample-late", TestCode: "purity", ReplicateNo: 1, Value: 99, Unit: "%"}
	if got := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{raw})[0]; got.Status != domain.InstrumentEventPendingAssociation {
		t.Fatalf("expected pending got %#v", got)
	}
	_ = mem.SaveSample(ctx, domain.Sample{Barcode: "sample-late", BatchID: "batch-1", AttemptNo: 1, Valid: true})
	if got := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{raw})[0]; got.Status != domain.InstrumentEventAccepted {
		t.Fatalf("expected accepted after association got %#v", got)
	}
}

func TestCrossBatchSampleDoesNotContributeCompleteness(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPublicService(t)
	created, samples := submitAndSplit(t, ctx, svc)
	other, otherSamples := submitAndSplit(t, ctx, svc)
	postResults(t, ctx, svc, otherSamples[1].Barcode, map[string]float64{"purity": 99, "germination": 90, "moisture": 10})
	summary, _, err := svc.BatchSummary(ctx, created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status == domain.StatusReleased || len(summary.MissingTests) == 0 {
		t.Fatalf("cross-batch results affected %s: %#v", samples[1].Barcode, summary)
	}
	otherSummary, _, _ := svc.BatchSummary(ctx, other.BatchID)
	if otherSummary.Status != domain.StatusReleased {
		t.Fatalf("expected other batch released got %#v", otherSummary)
	}
}

func TestConcurrentSourceEventIDDedupe(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 10, 0, 0, 0, time.UTC))
	mem := store.NewMemory()
	_ = mem.SaveSample(ctx, domain.Sample{Barcode: "sample-1", BatchID: "batch-1", AttemptNo: 1, Valid: true})
	normalizer := instrument.NewNormalizer(clock)
	ruleSet := api.DefaultRuleSet(clock.Now())
	raw := instrument.RawEvent{SourceEventID: "same-source", SampleBarcode: "sample-1", TestCode: "purity", ReplicateNo: 1, Value: 99, Unit: "%"}
	var wg sync.WaitGroup
	results := make(chan domain.InstrumentEventStatus, 32)
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{raw})[0].Status
		}()
	}
	wg.Wait()
	close(results)
	accepted := 0
	for status := range results {
		if status == domain.InstrumentEventAccepted {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("expected exactly one accepted event got %d", accepted)
	}
}

func TestNaturalKeyDifferentPayloadConflict(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 11, 0, 0, 0, time.UTC))
	mem := store.NewMemory()
	_ = mem.SaveSample(ctx, domain.Sample{Barcode: "sample-1", BatchID: "batch-1", AttemptNo: 1, Valid: true})
	normalizer := instrument.NewNormalizer(clock)
	ruleSet := api.DefaultRuleSet(clock.Now())
	first := instrument.RawEvent{SourceEventID: "evt-1", SampleBarcode: "sample-1", TestCode: "purity", ReplicateNo: 1, Value: 99, Unit: "%"}
	second := instrument.RawEvent{SourceEventID: "evt-2", SampleBarcode: "sample-1", TestCode: "purity", ReplicateNo: 1, Value: 98.5, Unit: "%"}
	_ = normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{first})
	got := normalizer.Submit(ctx, mem, ruleSet, []instrument.RawEvent{second})[0]
	if got.Status != domain.InstrumentEventConflict || got.ErrorClass != domain.ErrorNaturalKeyConflict {
		t.Fatalf("expected natural key conflict got %#v", got)
	}
}
