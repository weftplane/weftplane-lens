-- token_usage unification (design-lens §5.3, Postgres adaptation): one
-- deduplicated view over both metering sources — gateway usage-v1
-- records and llm.call spans. Dedup is query-time on the §5.3 matching
-- key (request_id when present, else {trace_id}:{span_id}); source
-- precedence picks the winner and the loser rows stay stored (estimation
-- audit). Expand-only: CREATE OR REPLACE + IF NOT EXISTS re-apply
-- harmlessly after a crash between apply and record.
--
-- Empty request_ids must NOT share a partition: every '' collapses to one
-- winner row and silently drops the rest, so nullif() routes them to
-- per-row fallback keys ('usage:'||id on the record side, the
-- {trace_id}:{span_id} pair on the span side).

create index if not exists spans_llm_call_idx
	on lens.spans (ts) where name = 'llm.call';

create or replace view lens.token_usage as
with usage_side as (
	select
		workspace_id, project_id, lease_id,
		release_cluster, release_namespace, release_name, release_digest,
		event_time, provider, model,
		tokens_in, tokens_out, cache_read_tokens, cache_write_tokens,
		case usage_source when 'provider-reported' then 'provider_reported' else 'estimated' end as token_source,
		cost_micros, cost_currency,
		coalesce(nullif(request_id, ''), 'usage:' || id) as dedup_key,
		'usage_record' as source_kind,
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
	dedup_key, source_kind
from ranked
where rn = 1;
