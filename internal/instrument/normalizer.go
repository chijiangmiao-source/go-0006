package instrument

import (
	"context"
	"fmt"
	"math"
	"sync"

	"seed-lot-release-lineage/internal/domain"
)

type SampleLookup interface {
	FindSample(context.Context, string) (domain.Sample, bool, error)
}

type RawEvent struct {
	SourceEventID      string
	Instrument         string
	RunID              string
	SampleBarcode      string
	TestCode           string
	ReplicateNo        int
	AttemptNo          int
	Value              float64
	Unit               string
	QualityFlag        domain.QualityFlag
	ContaminationLevel domain.ContaminationLevel
	PayloadFingerprint string
	CorrectionOf       string
}

type Receipt struct {
	SourceEventID string
	Status        domain.InstrumentEventStatus
	ErrorClass    domain.ErrorClass
	Result        domain.NormalizedResult
}

type Normalizer struct {
	mu          sync.Mutex
	clock       domain.Clock
	seenSource  map[string]string
	naturalSeen map[string]domain.NormalizedResult
}

func NewNormalizer(clock domain.Clock) *Normalizer {
	return &Normalizer{
		clock:       clock,
		seenSource:  map[string]string{},
		naturalSeen: map[string]domain.NormalizedResult{},
	}
}

func (n *Normalizer) Submit(ctx context.Context, lookup SampleLookup, rules domain.RuleSet, events []RawEvent) []Receipt {
	receipts := make([]Receipt, 0, len(events))
	for _, event := range events {
		receipts = append(receipts, n.submitOne(ctx, lookup, rules, event))
	}
	return receipts
}

func (n *Normalizer) submitOne(ctx context.Context, lookup SampleLookup, rules domain.RuleSet, event RawEvent) Receipt {
	n.mu.Lock()
	defer n.mu.Unlock()
	if event.SourceEventID == "" || event.SampleBarcode == "" || event.TestCode == "" {
		return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventInvalid, ErrorClass: domain.ErrorInvalidPayload}
	}
	event = EnsureFingerprint(event)
	event.TestCode = NormalizeTestCode(event.TestCode)
	event.Unit = NormalizeUnitToken(event.Unit)
	if previous, exists := n.seenSource[event.SourceEventID]; exists {
		status := domain.InstrumentEventDuplicate
		class := domain.ErrorNone
		if previous != event.PayloadFingerprint {
			status = domain.InstrumentEventConflict
			class = domain.ErrorNaturalKeyConflict
		}
		return Receipt{SourceEventID: event.SourceEventID, Status: status, ErrorClass: class}
	}
	sample, ok, err := lookup.FindSample(ctx, event.SampleBarcode)
	if err != nil || !ok {
		return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventPendingAssociation, ErrorClass: domain.ErrorMissingAssociation}
	}
	unit, ok := canonicalUnit(rules, event.TestCode, event.Unit)
	if !ok {
		n.seenSource[event.SourceEventID] = event.PayloadFingerprint
		return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventInvalid, ErrorClass: domain.ErrorUnknownUnit}
	}
	if math.IsNaN(event.Value) || math.IsInf(event.Value, 0) || event.Value < 0 {
		n.seenSource[event.SourceEventID] = event.PayloadFingerprint
		return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventInvalid, ErrorClass: domain.ErrorPhysicalRange}
	}
	result := domain.NormalizedResult{
		SampleBarcode:      event.SampleBarcode,
		BatchID:            sample.BatchID,
		TestCode:           event.TestCode,
		ReplicateNo:        event.ReplicateNo,
		AttemptNo:          chooseAttempt(event.AttemptNo, sample.AttemptNo),
		Value:              math.Round(event.Value*1000) / 1000,
		Unit:               unit,
		QualityFlag:        chooseQuality(event.QualityFlag),
		ContaminationLevel: chooseContamination(event.ContaminationLevel),
		NaturalKey:         naturalKey(event.SampleBarcode, event.TestCode, event.ReplicateNo, chooseAttempt(event.AttemptNo, sample.AttemptNo)),
		SourceEventID:      event.SourceEventID,
	}
	if previous, exists := n.naturalSeen[result.NaturalKey]; exists {
		if previous.Value == result.Value && previous.Unit == result.Unit && previous.ContaminationLevel == result.ContaminationLevel {
			n.seenSource[event.SourceEventID] = event.PayloadFingerprint
			return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventDuplicate, Result: previous}
		}
		n.seenSource[event.SourceEventID] = event.PayloadFingerprint
		return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventConflict, ErrorClass: domain.ErrorNaturalKeyConflict}
	}
	n.seenSource[event.SourceEventID] = event.PayloadFingerprint
	n.naturalSeen[result.NaturalKey] = result
	if n.clock != nil {
		_ = n.clock.Now()
	}
	return Receipt{SourceEventID: event.SourceEventID, Status: domain.InstrumentEventAccepted, Result: result}
}

func canonicalUnit(rules domain.RuleSet, testCode, unit string) (string, bool) {
	rule, ok := rules.Units[testCode]
	if !ok {
		return "", false
	}
	if unit == rule.Canonical {
		return rule.Canonical, true
	}
	for _, allowed := range rule.Convertible {
		if unit == allowed {
			return rule.Canonical, true
		}
	}
	return "", false
}

func naturalKey(sampleBarcode, testCode string, replicateNo, attemptNo int) string {
	return fmt.Sprintf("%s|%s|%d|%d", sampleBarcode, testCode, replicateNo, attemptNo)
}

func chooseAttempt(eventAttempt, sampleAttempt int) int {
	if eventAttempt > 0 {
		return eventAttempt
	}
	return sampleAttempt
}

func chooseQuality(flag domain.QualityFlag) domain.QualityFlag {
	if flag == "" {
		return domain.QualityOK
	}
	return flag
}

func chooseContamination(level domain.ContaminationLevel) domain.ContaminationLevel {
	if level == "" {
		return domain.ContaminationNone
	}
	return level
}
