package sampling

import "seed-lot-release-lineage/internal/domain"

type TargetPlan struct {
	ParentBarcode string
	Purposes      []domain.SamplePurpose
	AttemptNo     int
}

func InitialPlan(rootBarcode string) TargetPlan {
	return TargetPlan{
		ParentBarcode: rootBarcode,
		Purposes:      []domain.SamplePurpose{domain.SamplePrimary, domain.SampleWorking, domain.SampleParallel, domain.SampleRetain},
		AttemptNo:     1,
	}
}

func SamplesForPlan(batchID, taskID string, plan TargetPlan, completionKey string) []domain.Sample {
	samples := make([]domain.Sample, 0, len(plan.Purposes))
	attempt := plan.AttemptNo
	if attempt <= 0 {
		attempt = 1
	}
	for i, purpose := range plan.Purposes {
		samples = append(samples, domain.Sample{
			Barcode:        DeterministicBarcode(batchID, purpose, attempt, i+1),
			BatchID:        batchID,
			ParentBarcode:  plan.ParentBarcode,
			Purpose:        purpose,
			SamplingTaskID: taskID,
			AttemptNo:      attempt,
			CreatedEventID: completionKey,
			Valid:          true,
		})
	}
	return samples
}
