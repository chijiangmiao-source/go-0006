package store

var migrationStatements = []string{
	`create table if not exists schema_migrations(
		version integer primary key,
		applied_at text not null default current_timestamp
	)`,
	`create table if not exists batches(
		id text primary key,
		source_lot_id text not null,
		material_id text not null,
		status text not null,
		revision integer not null,
		rule_version text not null,
		rule_hash text not null,
		accepted_at text not null,
		payload blob not null
	)`,
	`create table if not exists samples(
		barcode text primary key,
		batch_id text not null,
		parent_barcode text,
		purpose text not null,
		attempt_no integer not null,
		valid integer not null,
		payload blob not null
	)`,
	`create index if not exists samples_batch_order on samples(batch_id, attempt_no, parent_barcode, barcode)`,
	`create table if not exists sampling_tasks(
		id text primary key,
		batch_id text not null,
		status text not null,
		lease_holder text,
		lease_until text,
		revision integer not null,
		payload blob not null
	)`,
	`create index if not exists sampling_tasks_status on sampling_tasks(status, lease_until)`,
	`create table if not exists instrument_events(
		source_event_id text primary key,
		status text not null,
		sample_barcode text,
		test_code text,
		correction_of text,
		payload blob not null
	)`,
	`create table if not exists normalized_results(
		natural_key text primary key,
		batch_id text not null,
		sample_barcode text not null,
		test_code text not null,
		attempt_no integer not null,
		source_event_id text not null,
		payload blob not null
	)`,
	`create index if not exists normalized_results_batch on normalized_results(batch_id, attempt_no, natural_key)`,
	`create table if not exists domain_events(
		batch_id text not null,
		sequence integer not null,
		event_id text not null,
		event_type text not null,
		from_status text not null,
		to_status text not null,
		rule_hash text not null,
		previous_hash text not null,
		hash text not null,
		payload blob not null,
		primary key(batch_id, sequence),
		unique(event_id)
	)`,
	`create table if not exists inbox(
		event_id text primary key,
		status text not null,
		available_at text not null,
		retry_count integer not null,
		payload blob not null
	)`,
	`create index if not exists inbox_due on inbox(available_at, status)`,
	`create table if not exists outbox(
		idempotency_key text primary key,
		batch_id text not null,
		event_sequence integer not null,
		notification text not null,
		next_attempt_at text not null,
		delivered_at text,
		payload blob not null
	)`,
	`insert or ignore into schema_migrations(version) values(1)`,
}
