package domain

import (
	"strings"
)

func ValidateBatchDraft(source SourceInfo, materialType string, steps []TreatmentStep, plan []TestPlanItem) []Problem {
	var problems []Problem
	if strings.TrimSpace(source.SourceLotID) == "" {
		problems = append(problems, NewProblem("missing_required_field", "source_lot_id", "source lot is required"))
	}
	if strings.TrimSpace(source.MaterialID) == "" {
		problems = append(problems, NewProblem("missing_required_field", "material_id", "material id is required"))
	}
	if strings.TrimSpace(materialType) == "" {
		problems = append(problems, NewProblem("missing_required_field", "material_type", "material type is required"))
	}
	seenSteps := map[int]bool{}
	for i, step := range steps {
		if step.Ordinal <= 0 {
			problems = append(problems, NewProblem("invalid_step", "treatments", "step ordinal must be positive"))
		}
		if seenSteps[step.Ordinal] {
			problems = append(problems, NewProblem("duplicate_step", "treatments", "step ordinal is duplicated"))
		}
		seenSteps[step.Ordinal] = true
		if step.PreviousStep >= step.Ordinal {
			problems = append(problems, NewProblem("invalid_step_link", "treatments", "previous step must be earlier"))
		}
		if step.PerformedAt.IsZero() && i > 0 {
			problems = append(problems, NewProblem("missing_required_field", "treatments.performed_at", "performed time is required for treatment chain"))
		}
	}
	seenPlan := map[string]bool{}
	for _, item := range plan {
		if strings.TrimSpace(item.TestCode) == "" {
			problems = append(problems, NewProblem("missing_required_field", "test_plan.test_code", "test code is required"))
		}
		if item.ReplicateNo <= 0 {
			problems = append(problems, NewProblem("invalid_replicate", "test_plan.replicate_no", "replicate must be positive"))
		}
		if item.AttemptNo <= 0 {
			problems = append(problems, NewProblem("invalid_attempt", "test_plan.attempt_no", "attempt must be positive"))
		}
		key := PlanKey("", item.TestCode, item.ReplicateNo, item.AttemptNo)
		if seenPlan[key] {
			problems = append(problems, NewProblem("duplicate_test_plan", "test_plan", "sample test definition is duplicated"))
		}
		seenPlan[key] = true
	}
	if len(plan) == 0 {
		problems = append(problems, NewProblem("missing_required_field", "test_plan", "at least one test plan item is required"))
	}
	return problems
}

func PlanKey(sampleID, testCode string, replicateNo, attemptNo int) string {
	return strings.Join([]string{sampleID, strings.ToLower(strings.TrimSpace(testCode)), intString(replicateNo), intString(attemptNo)}, "|")
}

func intString(v int) string {
	if v == 0 {
		return "0"
	}
	buf := make([]byte, 0, 12)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		buf = append(buf, byte('0'+v%10))
		v /= 10
	}
	if neg {
		buf = append(buf, '-')
	}
	for i, j := 0, len(buf)-1; i < j; i, j = i+1, j-1 {
		buf[i], buf[j] = buf[j], buf[i]
	}
	return string(buf)
}
