-- Aggregate metering records (design-lens §5.2): 1-minute rollups emitted
-- when per-span emission is too hot. They land in usage_records with an
-- aggregate_key (dedup_key = {bucket_start}:{release_digest}:{model}:agg)
-- and never participate in per-request dedup or trace correlation.
-- Expand-only/idempotent: column adds are IF NOT EXISTS and the view is
-- CREATE OR REPLACE with the new columns appended at the end.

alter table lens.usage_records
	add column if not exists aggregate boolean not null default false;
alter table lens.usage_records
	add column if not exists aggregate_key text;
alter table lens.usage_records
	add column if not exists aggregate_requests bigint not null default 0 check (aggregate_requests >= 0);

create unique index if not exists usage_records_aggregate_idx
	on lens.usage_records (workspace_id, aggregate_key)
	where aggregate_key is not null;

create or replace view lens.token_usage as
with usage_side as (
	select
		workspace_id, project_id, lease_id,
		release_cluster, release_namespace, release_name, release_digest,
		event_time, provider, model,
		tokens_in, tokens_out, cache_read_tokens, cache_write_tokens,
		case usage_source when 'provider-reported' then 'provider_reported' else 'estimated' end as token_source,
		cost_micros, cost_currency,
		case
			when aggregate then aggregate_key
			else coalesce(nullif(request_id, ''), 'usage:' || id)
		end as dedup_key,
		'usage_record' as source_kind,
		aggregate,
		aggregate_requests,
		case usage_source when 'provider-reported' then 3 else 1 end as precedence,
		ingest_ts
	from lens.usage_records
	where class = 'model'
),
span_side as (
	select
		workspace_id, project_id,
		null::uuid as lease_id,
		cluster as release_cluster,
		''::text as release_namespace,
		''::text as release_name,
		release_digest,
		ts as event_time,
		attributes->>'gen_ai.system' as provider,
		attributes->>'gen_ai.request.model' as model,
		(attributes->>'gen_ai.usage.input_tokens')::bigint as tokens_in,
		(attributes->>'gen_ai.usage.output_tokens')::bigint as tokens_out,
		coalesce((attributes->>'gen_ai.usage.cache_read_tokens')::bigint, 0) as cache_read_tokens,
		0::bigint as cache_write_tokens,
		'estimated' as token_source,
		null::bigint as cost_micros,
		null::text as cost_currency,
		coalesce(nullif(attributes->>'weftplane.request_id', ''), trace_id || ':' || span_id) as dedup_key,
		'span' as source_kind,
		false as aggregate,
		0::bigint as aggregate_requests,
		1 as precedence,
		ingest_ts
	from lens.spans
	where name = 'llm.call'
),
ranked as (
	select *, row_number() over (
		partition by workspace_id, dedup_key
		order by precedence desc, ingest_ts
	) as rn
	from (select * from usage_side union all select * from span_side) unified
)
select
	workspace_id, project_id, lease_id,
	release_cluster, release_namespace, release_name, release_digest,
	event_time, provider, model,
	tokens_in, tokens_out, cache_read_tokens, cache_write_tokens,
	token_source, cost_micros, cost_currency,
	dedup_key, source_kind,
	aggregate, aggregate_requests as requests
from ranked
where rn = 1;
