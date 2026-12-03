-- lens schema v1 (design-lens.md §4.2 adapted to Postgres per the Phase-4
-- wave-2 ruling; the ClickHouse sketch there is the Phase-6+ scaling path).
-- Idempotent: migrations are recorded in lens.schema_migrations only after
-- apply, and a crash between apply and record must re-apply harmlessly.

create table if not exists lens.usage_records (
	id bigint generated always as identity primary key,
	ingest_ts timestamptz not null default now(),
	-- sha256 over the scrubbed canonical record JSON; dedup for the
	-- gateway's crash-window redelivery (handoff ruling: unique + do
	-- nothing, so a redelivered batch is a no-op).
	canonical_hash bytea not null unique,
	usage_schema_version int not null,
	event_time timestamptz not null,
	request_id text not null default '',
	trace_id text not null default '',
	class text not null check (class in ('model', 'mcp', 'a2a')),
	workspace_id uuid not null,
	project_id uuid,
	release_cluster text not null,
	release_namespace text not null,
	release_name text not null,
	release_digest text not null check (release_digest ~ '^sha256:[0-9a-f]{64}$'),
	lease_id uuid,
	provider text not null,
	model text not null,
	region text,
	tokens_in bigint not null check (tokens_in >= 0),
	tokens_out bigint not null check (tokens_out >= 0),
	cache_read_tokens bigint not null default 0 check (cache_read_tokens >= 0),
	cache_write_tokens bigint not null default 0 check (cache_write_tokens >= 0),
	usage_source text not null check (usage_source in ('provider-reported', 'estimated')),
	cost_micros bigint check (cost_micros is null or cost_micros >= 0),
	cost_currency text,
	price_table_version int check (price_table_version is null or price_table_version >= 1),
	enforcement_mode text check (enforcement_mode in ('gateway', 'direct')),
	budget_scopes jsonb not null default '[]',
	failover boolean not null default false,
	rate_limited boolean not null default false,
	attempts jsonb,
	-- the scrubbed record exactly as received, unknown/additive fields
	-- retained (additive-within-major evolution, D-lens-04)
	raw jsonb not null
);

create index if not exists usage_records_release_idx
	on lens.usage_records (workspace_id, release_digest, event_time);
create index if not exists usage_records_request_idx
	on lens.usage_records (request_id);

create table if not exists lens.spans (
	id bigint generated always as identity primary key,
	ingest_ts timestamptz not null default now(),
	ts timestamptz not null,
	trace_id text not null,
	span_id text not null,
	parent_span_id text not null default '',
	name text not null,
	span_kind int not null default 0,
	status_code int not null default 0,
	status_message text not null default '',
	duration_ns bigint not null default 0,
	workspace_id uuid not null,
	project_id uuid,
	release_digest text not null default '',
	release_ref text not null default '',
	cluster text not null default '',
	provider text not null default '',
	model text not null default '',
	error_type text not null default '',
	attributes jsonb not null default '{}',
	resource_attributes jsonb not null default '{}',
	schema_version int not null default 1,
	unique (trace_id, span_id)
);

create index if not exists spans_release_idx
	on lens.spans (workspace_id, release_digest, ts);

create table if not exists lens.price_book (
	id bigint generated always as identity primary key,
	provider text not null,
	model text not null,
	unit text not null check (unit in ('input_token', 'output_token', 'request')),
	micros_per_unit bigint not null check (micros_per_unit >= 0),
	currency text not null default 'USD',
	valid_from timestamptz not null,
	valid_to timestamptz not null default 'infinity',
	created_at timestamptz not null default now(),
	unique (provider, model, unit, valid_from)
);

create table if not exists lens.deploy_events (
	id bigint generated always as identity primary key,
	ingest_ts timestamptz not null default now(),
	event_id uuid not null unique,
	event_time timestamptz not null,
	type text not null,
	wefteventversion int not null,
	workspace_id uuid not null,
	project_id uuid,
	release_namespace text not null default '',
	release_name text not null default '',
	release_digest text not null default '',
	cluster text not null default '',
	data jsonb not null default '{}'
);

create index if not exists deploy_events_release_idx
	on lens.deploy_events (workspace_id, release_namespace, release_name, event_time);
