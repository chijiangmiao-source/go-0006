package publictests

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"seed-lot-release-lineage/internal/app"
	"seed-lot-release-lineage/internal/domain"
	"seed-lot-release-lineage/internal/notify"
	"seed-lot-release-lineage/internal/store"
)

func TestLeaseRecoveryReopensExpiredTask(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 13, 0, 0, 0, time.UTC))
	repo := store.NewMemory()
	task := domain.SamplingTask{ID: "task", BatchID: "batch", Status: domain.SamplingTaskClaimed, LeaseHolder: "worker", LeaseUntil: clock.Now().Add(-time.Second)}
	_ = repo.SaveSamplingTask(ctx, task)
	report, err := store.Recover(ctx, repo, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(report.RecoveredTasks) != 1 || report.RecoveredTasks[0] != "task" {
		t.Fatalf("expected recovered task got %#v", report)
	}
}

func TestPendingInboxSurvivesRecoveryReport(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	now := time.Date(2026, 8, 26, 14, 0, 0, 0, time.UTC)
	_ = repo.SaveInbox(ctx, domain.InboxRecord{EventID: "evt-pending", Status: domain.InstrumentEventPendingAssociation, AvailableAt: now})
	report, err := store.Recover(ctx, repo, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.PendingInboxEvents) != 1 || report.PendingInboxEvents[0] != "evt-pending" {
		t.Fatalf("expected pending inbox in report got %#v", report)
	}
}

func TestNotificationFailureUsesDeterministicBackoff(t *testing.T) {
	ctx := context.Background()
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 15, 0, 0, 0, time.UTC))
	repo := store.NewMemory()
	svc, err := app.New(ctx, app.Options{Clock: clock, Repo: repo})
	if err != nil {
		t.Fatal(err)
	}
	record := notify.NewService(clock).NewRecord("batch", 1, "RELEASED")
	_ = repo.SaveOutbox(ctx, record)
	sender := notify.NewMemorySender()
	sender.FailFor[record.IdempotencyKey] = errors.New("temporary")
	changed, err := svc.DeliverNotifications(ctx, sender)
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 1 || changed[0].AttemptCount != 1 || !changed[0].NextAttemptAt.Equal(clock.Now().Add(time.Second)) {
		t.Fatalf("unexpected retry record %#v", changed)
	}
}

func TestSQLiteRestartRecoveryKeepsProjection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	repo, err := store.OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	clock := store.NewFixedClock(time.Date(2026, 8, 26, 16, 0, 0, 0, time.UTC))
	svc, err := app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: repo})
	if err != nil {
		t.Fatal(err)
	}
	created, samples := submitAndSplit(t, ctx, svc)
	postResults(t, ctx, svc, samples[1].Barcode, map[string]float64{"purity": 99, "germination": 91, "moisture": 10})
	_ = repo.Close()
	reopened, err := store.OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recovered, err := app.New(ctx, app.Options{Clock: clock, IDs: store.NewSequenceIDs(), Repo: reopened})
	if err != nil {
		t.Fatal(err)
	}
	summary, _, err := recovered.BatchSummary(ctx, created.BatchID)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Status != domain.StatusReleased {
		t.Fatalf("restart lost projection %#v", summary)
	}
}

func TestEventReplayMatchesContinuousRun(t *testing.T) {
	ctx := context.Background()
	repo := store.NewMemory()
	_, err := repo.AppendDomainEvent(ctx, domain.DomainEvent{BatchID: "batch", Type: "a", FromStatus: domain.StatusAccepted, ToStatus: domain.StatusSplitPending, RuleHash: "h"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.AppendDomainEvent(ctx, domain.DomainEvent{BatchID: "batch", Type: "b", FromStatus: domain.StatusSplitPending, ToStatus: domain.StatusTesting, RuleHash: "h"})
	if err != nil {
		t.Fatal(err)
	}
	first, _ := repo.EventsForBatch(ctx, "batch")
	if err := repo.VerifyEventChain(ctx); err != nil {
		t.Fatal(err)
	}
	second, _ := repo.EventsForBatch(ctx, "batch")
	if len(first) != len(second) || first[1].Hash != second[1].Hash || first[1].PreviousHash != second[1].PreviousHash {
		t.Fatalf("replay mismatch first=%#v second=%#v", first, second)
	}
}
