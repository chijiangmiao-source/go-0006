package publictests

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/instrument"
	"seed-lot-release-lineage/internal/store"
)

func TestModel_TransitionOutboxFailureIsAtomic(t *testing.T) {
	cases := []struct {
		name          string
		seed          map[string]float64
		triggerCode   string
		triggerValue  float64
		triggerUnit   string
		contamination domain.ContaminationLevel
	}{
		{
			name:         "release",
			seed:         map[string]float64{"purity": 99, "germination": 91},
			triggerCode:  "moisture",
			triggerValue: 10,
			triggerUnit:  "%",
		},
		{
			name:         "return",
			seed:         map[string]float64{"germination": 91, "moisture": 10},
			triggerCode:  "purity",
			triggerValue: 80,
			triggerUnit:  "%",
		},
		{
			name:          "quarantine",
			seed:          map[string]float64{},
			triggerCode:   "contamination",
			triggerValue:  1,
			triggerUnit:   "flag",
			contamination: domain.ContaminationConfirmed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "state.db")
			repo, err := store.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			clock := store.NewFixedClock(time.Date(2026, 8, 26, 17, 0, 0, 0, time.UTC))
			svc, err := app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: repo})
			if err != nil {
				t.Fatal(err)
			}
			created, samples := submitAndSplit(t, ctx, svc)
			working := samples[1].Barcode
			for code, value := range tc.seed {
				receipts, receiveErr := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
					SourceEventID: "seed-" + tc.name + "-" + code,
					SampleBarcode: working,
					TestCode:      code,
					ReplicateNo:   1,
					Value:         value,
					Unit:          "%",
				}})
				if receiveErr != nil || len(receipts) != 1 || receipts[0].Status != domain.InstrumentEventAccepted {
					t.Fatalf("seed result %s failed: receipts=%#v err=%v", code, receipts, receiveErr)
				}
			}

			before, ok, err := svc.BatchSummary(ctx, created.BatchID)
			if err != nil || !ok {
				t.Fatalf("read pre-transition batch: ok=%v err=%v", ok, err)
			}
			beforeEvents, err := svc.Events(ctx, created.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			beforeOutbox, err := repo.Outbox(ctx)
			if err != nil {
				t.Fatal(err)
			}

			faultDB, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = faultDB.ExecContext(ctx, `create trigger fail_transition_outbox before insert on outbox begin select raise(fail, 'temporary outbox failure'); end`); err != nil {
				_ = faultDB.Close()
				t.Fatal(err)
			}
			_ = faultDB.Close()

			_, transitionErr := svc.ReceiveInstrumentEvents(ctx, []instrument.RawEvent{{
				SourceEventID:      "trigger-" + tc.name,
				SampleBarcode:      working,
				TestCode:           tc.triggerCode,
				ReplicateNo:        1,
				Value:              tc.triggerValue,
				Unit:               tc.triggerUnit,
				ContaminationLevel: tc.contamination,
			}})
			if transitionErr == nil {
				t.Error("expected the injected outbox write failure to be returned")
			}
			if err := repo.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := store.OpenSQLite(ctx, path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			restarted, err := app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: reopened})
			if err != nil {
				t.Fatal(err)
			}
			after, ok, err := restarted.BatchSummary(ctx, created.BatchID)
			if err != nil || !ok {
				t.Fatalf("read restarted batch: ok=%v err=%v", ok, err)
			}
			if after.Status != before.Status || after.Revision != before.Revision || after.LockEpoch != before.LockEpoch {
				t.Errorf("batch changed across failed transition: before=%#v after=%#v", before, after)
			}
			afterEvents, err := restarted.Events(ctx, created.BatchID)
			if err != nil {
				t.Fatal(err)
			}
			if len(afterEvents) != len(beforeEvents) {
				t.Errorf("domain events changed across failed transition: before=%d after=%d", len(beforeEvents), len(afterEvents))
			}
			afterOutbox, err := reopened.Outbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(afterOutbox) != len(beforeOutbox) {
				t.Errorf("outbox changed across failed transition: before=%d after=%d", len(beforeOutbox), len(afterOutbox))
			}
		})
	}
}
