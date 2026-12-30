-- Operational tables for the v1.0.x gap-closure batch: opt-in span
-- bodies (§7.2), ingest credential records (§7.1), purge ledger (§5.7 /
-- §4.2), and the Lens-held deploy-event cursor (§3.3). Idempotent:
-- IF NOT EXISTS re-applies harmlessly after a crash.

create table if not exists lens.span_bodies (
	id bigint generated always as identity primary key,
	ingest_ts timestamptz not null default now(),
	ts timestamptz not null,
	trace_id text not null,
	span_id text not null,
	workspace_id uuid not null,
	kind text not null check (kind in ('prompt', 'completion', 'tool_input', 'tool_output')),
	body_redacted text not null,
	redaction_ruleset int not null check (redaction_ruleset >= 1),
	char_count int not null check (char_count >= 0),
	truncated boolean not null default false,
	retention_days smallint not null default 7 check (retention_days in (7, 14, 30)),
	unique (trace_id, span_id, kind)
);

create index if not exists span_bodies_workspace_ts_idx
	on lens.span_bodies (workspace_id, ts);

create index if not exists span_bodies_trace_idx
	on lens.span_bodies (trace_id);

create table if not exists lens.ingest_credentials (
	id bigint generated always as identity primary key,
	token_hash bytea not null unique,
	cluster text not null,
	workspace_id uuid not null,
	created_at timestamptz not null default now(),
	revoked_at timestamptz
);

create table if not exists lens.purge_ledger (
	purge_id uuid primary key,
	workspace_id uuid not null,
	requested_by uuid,
	requested_at timestamptz not null default now(),
	scope jsonb not null default '{}',
	status text not null default 'pending'
		check (status in ('pending', 'running', 'completed', 'failed')),
	rows_deleted jsonb not null default '{}',
	attempts int not null default 0 check (attempts >= 0),
	last_error text,
	completed_at timestamptz
);

create index if not exists purge_ledger_workspace_requested_idx
	on lens.purge_ledger (workspace_id, requested_at);

create table if not exists lens.event_cursors (
	name text primary key,
	cursor_event_id uuid,
	updated_at timestamptz not null default now()
);
