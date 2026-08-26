package domain

import "sort"

type BatchSummary struct {
	BatchID          string         `json:"batch_id"`
	Status           BatchStatus    `json:"status"`
	Revision         uint64         `json:"revision"`
	LockEpoch        uint64         `json:"lock_epoch"`
	RuleVersion      string         `json:"rule_version"`
	RuleHash         string         `json:"rule_hash"`
	CompleteTests    []string       `json:"complete_tests"`
	MissingTests     []string       `json:"missing_tests"`
	FailureReasons   []string       `json:"failure_reasons"`
	TestingDeadline  string         `json:"testing_deadline"`
	InitialTaskID    string         `json:"initial_sampling_task"`
	ExpectedTestPlan []TestPlanItem `json:"expected_test_plan"`
}

func SummarizeBatch(batch Batch, required []string, results []NormalizedResult, decision DecisionRecord) BatchSummary {
	complete := map[string]bool{}
	for _, result := range results {
		if result.BatchID == batch.ID && result.QualityFlag != QualityHardFail {
			complete[result.TestCode] = true
		}
	}
	var completeTests, missingTests []string
	sort.Strings(required)
	for _, test := range required {
		if complete[test] || decision.Completeness[test] {
			completeTests = append(completeTests, test)
		} else {
			missingTests = append(missingTests, test)
		}
	}
	sort.Strings(completeTests)
	sort.Strings(missingTests)
	return BatchSummary{
		BatchID:          batch.ID,
		Status:           batch.Status,
		Revision:         batch.Revision,
		LockEpoch:        batch.LockEpoch,
		RuleVersion:      batch.RuleVersion,
		RuleHash:         batch.RuleHash,
		CompleteTests:    completeTests,
		MissingTests:     missingTests,
		FailureReasons:   append([]string(nil), decision.FailureReasons...),
		TestingDeadline:  batch.TestingDeadline.UTC().Format("2006-01-02T15:04:05Z07:00"),
		InitialTaskID:    batch.InitialSamplingTask,
		ExpectedTestPlan: append([]TestPlanItem(nil), batch.ExpectedTestPlan...),
	}
}
