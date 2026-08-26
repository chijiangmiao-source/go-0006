package app

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"seed-lot-release-lineage/internal/domain"
)

func DefaultRuleSet(now time.Time) domain.RuleSet {
	set := domain.RuleSet{
		Version:       "v1",
		PublishedAt:   now.UTC().Add(-time.Hour),
		EffectiveAt:   now.UTC().Add(-time.Hour),
		Published:     true,
		RequiredTests: []string{"purity", "germination", "moisture"},
		Units: map[string]domain.UnitRule{
			"purity":        {Canonical: "%", Convertible: []string{"percent", "pct"}},
			"germination":   {Canonical: "%", Convertible: []string{"percent", "pct"}},
			"moisture":      {Canonical: "%", Convertible: []string{"percent", "pct"}},
			"impurity":      {Canonical: "%", Convertible: []string{"percent", "pct"}},
			"contamination": {Canonical: "flag", Convertible: []string{"enum"}},
		},
		Thresholds: map[string]domain.ThresholdRule{
			"purity":      {Min: 98, Max: 100, CriticalLow: 95, CriticalHigh: 100, Retestable: true},
			"germination": {Min: 85, Max: 100, CriticalLow: 80, CriticalHigh: 100, Retestable: true},
			"moisture":    {Min: 0, Max: 12, CriticalLow: 0, CriticalHigh: 14, Retestable: true},
		},
		ParallelDelta: map[string]float64{
			"purity":      1.0,
			"germination": 5.0,
			"moisture":    0.6,
		},
		RetestLimit:   2,
		TimeoutPolicy: "retest-before-return",
	}
	set.ContentHash = RuleHash(set)
	return set
}

func RuleHash(set domain.RuleSet) string {
	copySet := set
	copySet.ContentHash = ""
	payload, _ := json.Marshal(copySet)
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
