package rules

import (
	"fmt"
	"math"
	"sort"

	"seed-lot-release-lineage/internal/domain"
)

func (e *Engine) parallelIssues(set domain.RuleSet, results []domain.NormalizedResult, batchID string) []string {
	byTestAttempt := map[string][]domain.NormalizedResult{}
	for _, result := range results {
		if result.BatchID != batchID || result.ReplicateNo <= 0 {
			continue
		}
		key := fmt.Sprintf("%s|%d", result.TestCode, result.AttemptNo)
		byTestAttempt[key] = append(byTestAttempt[key], result)
	}
	var issues []string
	for key, group := range byTestAttempt {
		if len(group) < 2 {
			continue
		}
		sort.Slice(group, func(i, j int) bool { return group[i].ReplicateNo < group[j].ReplicateNo })
		testCode := group[0].TestCode
		allowed, ok := set.ParallelDelta[testCode]
		if !ok || allowed <= 0 {
			continue
		}
		minValue, maxValue := group[0].Value, group[0].Value
		for _, result := range group[1:] {
			minValue = math.Min(minValue, result.Value)
			maxValue = math.Max(maxValue, result.Value)
		}
		if maxValue-minValue > allowed {
			issues = append(issues, fmt.Sprintf("parallel_delta %s %.3f > %.3f", key, maxValue-minValue, allowed))
		}
	}
	sort.Strings(issues)
	return issues
}
