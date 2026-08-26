package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"seed-lot-release-lineage/internal/domain"

	_ "modernc.org/sqlite"
)

type SQLite struct {
	db *sql.DB
}

func OpenSQLite(ctx context.Context, path string) (*SQLite, error) {
	if path == "" {
		path = "seed-lot-release-lineage.db"
	}
	if path != ":memory:" {
		if !filepath.IsLocal(path) && !filepath.IsAbs(path) {
			return nil, fmt.Errorf("database path %q is not local", path)
		}
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	s := &SQLite{db: db}
	if err := s.configure(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := s.Migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLite) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *SQLite) configure(ctx context.Context) error {
	settings := []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
	}
	for _, statement := range settings {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("configure sqlite %q: %w", statement, err)
		}
	}
	return nil
}

func (s *SQLite) Migrate(ctx context.Context) error {
	for _, statement := range migrationStatements {
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("migrate sqlite: %w", err)
		}
	}
	return nil
}

func (s *SQLite) SaveBatch(ctx context.Context, batch domain.Batch) error {
	payload, err := encodeJSON(batch)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into batches(id, source_lot_id, material_id, status, revision, rule_version, rule_hash, accepted_at, payload)
values(?,?,?,?,?,?,?,?,?)
on conflict(id) do update set source_lot_id=excluded.source_lot_id, material_id=excluded.material_id, status=excluded.status,
revision=excluded.revision, rule_version=excluded.rule_version, rule_hash=excluded.rule_hash, accepted_at=excluded.accepted_at, payload=excluded.payload`,
		batch.ID, batch.Source.SourceLotID, batch.Source.MaterialID, string(batch.Status), batch.Revision, batch.RuleVersion, batch.RuleHash, batch.AcceptedAt.UTC().Format(time.RFC3339Nano), payload)
	return err
}

func (s *SQLite) FindBatch(ctx context.Context, id string) (domain.Batch, bool, error) {
	var payload []byte
	err := s.db.QueryRowContext(ctx, `select payload from batches where id = ?`, id).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Batch{}, false, nil
	}
	if err != nil {
		return domain.Batch{}, false, err
	}
	batch, err := decodeJSON[domain.Batch](payload)
	return batch, err == nil, err
}

func (s *SQLite) SaveSample(ctx context.Context, sample domain.Sample) error {
	payload, err := encodeJSON(sample)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into samples(barcode, batch_id, parent_barcode, purpose, attempt_no, valid, payload)
values(?,?,?,?,?,?,?)
on conflict(barcode) do update set batch_id=excluded.batch_id, parent_barcode=excluded.parent_barcode, purpose=excluded.purpose,
attempt_no=excluded.attempt_no, valid=excluded.valid, payload=excluded.payload`,
		sample.Barcode, sample.BatchID, sample.ParentBarcode, string(sample.Purpose), sample.AttemptNo, sample.Valid, payload)
	return err
}

func (s *SQLite) FindSample(ctx context.Context, barcode string) (domain.Sample, bool, error) {
	var payload []byte
	err := s.db.QueryRowContext(ctx, `select payload from samples where barcode = ?`, barcode).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.Sample{}, false, nil
	}
	if err != nil {
		return domain.Sample{}, false, err
	}
	sample, err := decodeJSON[domain.Sample](payload)
	return sample, err == nil, err
}

func (s *SQLite) SamplesForBatch(ctx context.Context, batchID string) ([]domain.Sample, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from samples where batch_id = ? order by attempt_no, parent_barcode, barcode`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var samples []domain.Sample
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		sample, err := decodeJSON[domain.Sample](payload)
		if err != nil {
			return nil, err
		}
		samples = append(samples, sample)
	}
	return samples, rows.Err()
}

func (s *SQLite) SaveSamplingTask(ctx context.Context, task domain.SamplingTask) error {
	payload, err := encodeJSON(task)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into sampling_tasks(id, batch_id, status, lease_holder, lease_until, revision, payload)
values(?,?,?,?,?,?,?)
on conflict(id) do update set batch_id=excluded.batch_id, status=excluded.status, lease_holder=excluded.lease_holder,
lease_until=excluded.lease_until, revision=excluded.revision, payload=excluded.payload`,
		task.ID, task.BatchID, string(task.Status), task.LeaseHolder, task.LeaseUntil.UTC().Format(time.RFC3339Nano), task.Revision, payload)
	return err
}

func (s *SQLite) FindSamplingTask(ctx context.Context, id string) (domain.SamplingTask, bool, error) {
	var payload []byte
	err := s.db.QueryRowContext(ctx, `select payload from sampling_tasks where id = ?`, id).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.SamplingTask{}, false, nil
	}
	if err != nil {
		return domain.SamplingTask{}, false, err
	}
	task, err := decodeJSON[domain.SamplingTask](payload)
	return task, err == nil, err
}

func (s *SQLite) SamplingTasks(ctx context.Context) ([]domain.SamplingTask, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from sampling_tasks order by id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []domain.SamplingTask
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		task, err := decodeJSON[domain.SamplingTask](payload)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (s *SQLite) SaveInstrumentEvent(ctx context.Context, event domain.InstrumentEvent) error {
	payload, err := encodeJSON(event)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into instrument_events(source_event_id, status, sample_barcode, test_code, correction_of, payload)
values(?,?,?,?,?,?)
on conflict(source_event_id) do update set status=excluded.status, sample_barcode=excluded.sample_barcode,
test_code=excluded.test_code, correction_of=excluded.correction_of, payload=excluded.payload`,
		event.SourceEventID, string(event.Status), event.SampleBarcode, event.TestCode, event.CorrectionOf, payload)
	return err
}

func (s *SQLite) FindInstrumentEvent(ctx context.Context, sourceEventID string) (domain.InstrumentEvent, bool, error) {
	var payload []byte
	err := s.db.QueryRowContext(ctx, `select payload from instrument_events where source_event_id = ?`, sourceEventID).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.InstrumentEvent{}, false, nil
	}
	if err != nil {
		return domain.InstrumentEvent{}, false, err
	}
	event, err := decodeJSON[domain.InstrumentEvent](payload)
	return event, err == nil, err
}

func (s *SQLite) SaveNormalizedResult(ctx context.Context, result domain.NormalizedResult) error {
	payload, err := encodeJSON(result)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into normalized_results(natural_key, batch_id, sample_barcode, test_code, attempt_no, source_event_id, payload)
values(?,?,?,?,?,?,?)
on conflict(natural_key) do update set batch_id=excluded.batch_id, sample_barcode=excluded.sample_barcode,
test_code=excluded.test_code, attempt_no=excluded.attempt_no, source_event_id=excluded.source_event_id, payload=excluded.payload`,
		result.NaturalKey, result.BatchID, result.SampleBarcode, result.TestCode, result.AttemptNo, result.SourceEventID, payload)
	return err
}

func (s *SQLite) ResultsForBatch(ctx context.Context, batchID string) ([]domain.NormalizedResult, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from normalized_results where batch_id = ? order by attempt_no, natural_key`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var results []domain.NormalizedResult
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		result, err := decodeJSON[domain.NormalizedResult](payload)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, rows.Err()
}

func (s *SQLite) AppendDomainEvent(ctx context.Context, event domain.DomainEvent) (domain.DomainEvent, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return event, err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	var sequence uint64
	var previous string
	row := tx.QueryRowContext(ctx, `select sequence, hash from domain_events where batch_id = ? order by sequence desc limit 1`, event.BatchID)
	if scanErr := row.Scan(&sequence, &previous); scanErr != nil && !errors.Is(scanErr, sql.ErrNoRows) {
		err = scanErr
		return event, err
	}
	event.Sequence = sequence + 1
	event.PreviousHash = previous
	if event.ID == "" {
		event.ID = fmt.Sprintf("%s-%06d", event.BatchID, event.Sequence)
	}
	event.Hash = EventHash(event)
	payload, encErr := encodeJSON(event)
	if encErr != nil {
		err = encErr
		return event, err
	}
	_, err = tx.ExecContext(ctx, `insert into domain_events(batch_id, sequence, event_id, event_type, from_status, to_status, rule_hash, previous_hash, hash, payload)
values(?,?,?,?,?,?,?,?,?,?)`, event.BatchID, event.Sequence, event.ID, event.Type, string(event.FromStatus), string(event.ToStatus), event.RuleHash, event.PreviousHash, event.Hash, payload)
	if err != nil {
		return event, err
	}
	err = tx.Commit()
	return event, err
}

func (s *SQLite) EventsForBatch(ctx context.Context, batchID string) ([]domain.DomainEvent, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from domain_events where batch_id = ? order by sequence`, batchID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []domain.DomainEvent
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		event, err := decodeJSON[domain.DomainEvent](payload)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, rows.Err()
}

func (s *SQLite) VerifyEventChain(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `select batch_id, payload from domain_events order by batch_id, sequence`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type pair struct {
		batchID string
		event   domain.DomainEvent
	}
	var pairs []pair
	for rows.Next() {
		var batchID string
		var payload []byte
		if err := rows.Scan(&batchID, &payload); err != nil {
			return err
		}
		event, err := decodeJSON[domain.DomainEvent](payload)
		if err != nil {
			return err
		}
		pairs = append(pairs, pair{batchID: batchID, event: event})
	}
	if err := rows.Err(); err != nil {
		return err
	}
	lastSeq := map[string]uint64{}
	lastHash := map[string]string{}
	for _, item := range pairs {
		event := item.event
		if event.Sequence != lastSeq[item.batchID]+1 {
			return fmt.Errorf("batch %s event sequence gap at %d", item.batchID, event.Sequence)
		}
		if event.PreviousHash != lastHash[item.batchID] {
			return fmt.Errorf("batch %s event previous hash mismatch at %d", item.batchID, event.Sequence)
		}
		if event.Hash != EventHash(event) {
			return fmt.Errorf("batch %s event hash mismatch at %d", item.batchID, event.Sequence)
		}
		lastSeq[item.batchID] = event.Sequence
		lastHash[item.batchID] = event.Hash
	}
	return nil
}

func (s *SQLite) SaveInbox(ctx context.Context, record domain.InboxRecord) error {
	payload, err := encodeJSON(record)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into inbox(event_id, status, available_at, retry_count, payload)
values(?,?,?,?,?)
on conflict(event_id) do update set status=excluded.status, available_at=excluded.available_at, retry_count=excluded.retry_count, payload=excluded.payload`,
		record.EventID, string(record.Status), record.AvailableAt.UTC().Format(time.RFC3339Nano), record.RetryCount, payload)
	return err
}

func (s *SQLite) DueInbox(ctx context.Context, now time.Time) ([]domain.InboxRecord, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from inbox where available_at <= ? order by event_id`, now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanInboxRows(rows)
}

func (s *SQLite) PendingInbox(ctx context.Context) ([]domain.InboxRecord, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from inbox where status = ? order by event_id`, string(domain.InstrumentEventPendingAssociation))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanInboxRows(rows)
}

func (s *SQLite) SaveOutbox(ctx context.Context, record domain.OutboxRecord) error {
	payload, err := encodeJSON(record)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `insert into outbox(idempotency_key, batch_id, event_sequence, notification, next_attempt_at, delivered_at, payload)
values(?,?,?,?,?,?,?)
on conflict(idempotency_key) do update set batch_id=excluded.batch_id, event_sequence=excluded.event_sequence,
notification=excluded.notification, next_attempt_at=excluded.next_attempt_at, delivered_at=excluded.delivered_at, payload=excluded.payload`,
		record.IdempotencyKey, record.BatchID, record.EventSequence, record.Notification, record.NextAttemptAt.UTC().Format(time.RFC3339Nano), record.DeliveredAt.UTC().Format(time.RFC3339Nano), payload)
	return err
}

func (s *SQLite) Outbox(ctx context.Context) ([]domain.OutboxRecord, error) {
	rows, err := s.db.QueryContext(ctx, `select payload from outbox order by idempotency_key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var records []domain.OutboxRecord
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		record, err := decodeJSON[domain.OutboxRecord](payload)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].IdempotencyKey < records[j].IdempotencyKey })
	return records, rows.Err()
}

func scanInboxRows(rows *sql.Rows) ([]domain.InboxRecord, error) {
	var records []domain.InboxRecord
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		record, err := decodeJSON[domain.InboxRecord](payload)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

var _ Repository = (*SQLite)(nil)
