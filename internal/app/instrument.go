package app

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
)

type EventReceipt struct {
	SourceEventID string                       `json:"source_event_id"`
	Status        domain.InstrumentEventStatus `json:"status"`
	ErrorClass    domain.ErrorClass            `json:"error_class,omitempty"`
	Result        domain.NormalizedResult      `json:"result,omitempty"`
}

func (s *Service) ReceiveInstrumentEvents(ctx context.Context, events []instrument.RawEvent) ([]EventReceipt, error) {
	ruleSet, ok := s.rules.SelectRuleSet(s.clock.Now().UTC())
	if !ok {
		return nil, rulesUnavailable()
	}
	receipts := make([]EventReceipt, 0, len(events))
	for _, raw := range events {
		payload, _ := json.Marshal(raw)
		stored := domain.InstrumentEvent{
			SourceEventID: raw.SourceEventID,
			Instrument:    raw.Instrument,
			RunID:         raw.RunID,
			SampleBarcode: raw.SampleBarcode,
			TestCode:      raw.TestCode,
			ReplicateNo:   raw.ReplicateNo,
			AttemptNo:     raw.AttemptNo,
			RawPayload:    string(payload),
			ReceivedAt:    s.clock.Now().UTC(),
			CorrectionOf:  raw.CorrectionOf,
		}
		receipt := s.normalizer.Submit(ctx, s.repo, ruleSet, []instrument.RawEvent{raw})[0]
		stored.Status = receipt.Status
		stored.ErrorClass = receipt.ErrorClass
		if err := s.repo.SaveInstrumentEvent(ctx, stored); err != nil {
			return nil, err
		}
		if receipt.Status == domain.InstrumentEventPendingAssociation {
			wait := time.Duration(1+stored.RetryCount) * time.Second
			_ = s.repo.SaveInbox(ctx, domain.InboxRecord{EventID: raw.SourceEventID, Status: receipt.Status, AvailableAt: s.clock.Now().UTC().Add(wait), RetryCount: stored.RetryCount})
		}
		if receipt.Status == domain.InstrumentEventAccepted {
			if err := s.repo.SaveNormalizedResult(ctx, receipt.Result); err != nil {
				return nil, err
			}
			batch, ok, err := s.repo.FindBatch(ctx, receipt.Result.BatchID)
			if err != nil {
				return nil, err
			}
			if ok {
				_, _ = s.evaluateAndPersist(ctx, batch, raw.SourceEventID)
			}
		}
		receipts = append(receipts, EventReceipt{
			SourceEventID: receipt.SourceEventID,
			Status:        receipt.Status,
			ErrorClass:    receipt.ErrorClass,
			Result:        receipt.Result,
		})
	}
	return receipts, nil
}

func (s *Service) CorrectInstrumentEvent(ctx context.Context, eventID string, correction instrument.RawEvent) (EventReceipt, error) {
	original, ok, err := s.repo.FindInstrumentEvent(ctx, eventID)
	if err != nil {
		return EventReceipt{}, err
	}
	if !ok {
		return EventReceipt{}, fmt.Errorf("correction target %s not found", eventID)
	}
	correction.CorrectionOf = original.SourceEventID
	if correction.SourceEventID == "" {
		correction.SourceEventID = original.SourceEventID + "-correction"
	}
	receipts, err := s.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{correction})
	if err != nil {
		return EventReceipt{}, err
	}
	return receipts[0], nil
}

func rulesUnavailable() error {
	return fmt.Errorf("rule set unavailable")
}
