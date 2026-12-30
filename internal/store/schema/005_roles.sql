-- Single-writer role split (design-lens §4.1, §7.4).
-- lens_writer: Lens components only — INSERT plus bounded mutation/DDL
--   paths; no grants outside the lens schema are created here.
-- lens_reader: SELECT-only escape hatch, NOLOGIN (disabled by default; an
--   operator must explicitly GRANT LOGIN / membership and logs that act).
--   It is never granted span_bodies, ingest_credentials, or
--   schema_migrations. The token_usage view is selectable without base
--   table grants on the excluded tables.
-- Idempotent: role creation is guarded; GRANT/REVOKE re-apply cleanly.

do $$
begin
	if not exists (select 1 from pg_roles where rolname = 'lens_writer') then
		create role lens_writer nologin;
	end if;
	if not exists (select 1 from pg_roles where rolname = 'lens_reader') then
		create role lens_reader nologin;
	end if;
end
$$;

grant usage, create on schema lens to lens_writer;
grant select, insert, update, delete on all tables in schema lens to lens_writer;
-- token_usage is a SELECT-only projection; ALL TABLES also covers views,
-- so revoke the writer's DML grants on the non-updatable view.
revoke insert, update, delete on lens.token_usage from lens_writer;
grant usage, select on all sequences in schema lens to lens_writer;
alter default privileges in schema lens grant select, insert, update, delete on tables to lens_writer;
alter default privileges in schema lens grant usage, select on sequences to lens_writer;

revoke all on all tables in schema lens from lens_reader;
revoke all on all sequences in schema lens from lens_reader;
grant usage on schema lens to lens_reader;
grant select on lens.usage_records, lens.spans, lens.price_book, lens.deploy_events,
	lens.purge_ledger, lens.event_cursors, lens.token_usage to lens_reader;
