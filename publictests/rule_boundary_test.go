package publictests

import (
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/rules"
)

func TestRuleBoundaryBeforeEffectiveUsesOldVersion(t *testing.T) {
	engine := boundaryEngine(t)
	set, ok := engine.SelectRuleSet(boundaryBase().Add(-time.Nanosecond))
	if !ok || set.Version != "v1" {
		t.Fatalf("got %#v ok=%v", set, ok)
	}
}

func TestRuleBoundaryExactEffectiveUsesNewVersion(t *testing.T) {
	engine := boundaryEngine(t)
	set, ok := engine.SelectRuleSet(boundaryBase())
	if !ok || set.Version != "v2" {
		t.Fatalf("got %#v ok=%v", set, ok)
	}
}

func TestRuleBoundaryAfterEffectiveUsesNewVersion(t *testing.T) {
	engine := boundaryEngine(t)
	set, ok := engine.SelectRuleSet(boundaryBase().Add(time.Nanosecond))
	if !ok || set.Version != "v2" {
		t.Fatalf("got %#v ok=%v", set, ok)
	}
}

func TestRetestKeepsBatchRuleVersionAfterNewPublish(t *testing.T) {
	base := boundaryBase()
	old := app.DefaultRuleSet(base.Add(-time.Hour))
	old.Version = "v1"
	old.EffectiveAt = base.Add(-time.Hour)
	old.ContentHash = "old-hash"
	newer := app.DefaultRuleSet(base.Add(time.Hour))
	newer.Version = "v2"
	newer.EffectiveAt = base.Add(time.Hour)
	newer.ContentHash = "new-hash"
	engine, err := rules.NewEngine([]domain.RuleSet{old, newer})
	if err != nil {
		t.Fatal(err)
	}
	batch := domain.Batch{ID: "batch-old", Status: domain.StatusTesting, RuleVersion: "v1", RuleHash: "old-hash"}
	decision, err := engine.Evaluate(batch, []domain.NormalizedResult{
		result("batch-old", "s", "purity", 96, domain.ContaminationNone),
		result("batch-old", "s", "germination", 90, domain.ContaminationNone),
		result("batch-old", "s", "moisture", 10, domain.ContaminationNone),
	})
	if err != nil {
		t.Fatal(err)
	}
	if decision.RuleHash != "old-hash" || decision.RuleVersion != "v1" || decision.ToStatus != domain.StatusRetestPending {
		t.Fatalf("expected fixed old rule retest got %#v", decision)
	}
}

func boundaryBase() time.Time {
	return time.Date(2026, 8, 26, 12, 0, 0, 0, time.UTC)
}

func boundaryEngine(t *testing.T) *rules.Engine {
	t.Helper()
	base := boundaryBase()
	engine, err := rules.NewEngine([]domain.RuleSet{
		{Version: "v1", EffectiveAt: base.Add(-time.Hour), Published: true, ContentHash: "old"},
		{Version: "v2", EffectiveAt: base, Published: true, ContentHash: "new"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return engine
}
