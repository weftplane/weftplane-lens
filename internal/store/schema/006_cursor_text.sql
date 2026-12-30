-- Event cursors retain rejected envelope ids verbatim, including invalid
-- UUIDs, so Core does not replay a permanently rejected envelope forever.
-- Expand-only: uuid values cast losslessly to text and text is the wider type.
do $$
begin
	if exists (
		select 1 from information_schema.columns
		where table_schema = 'lens'
		  and table_name = 'event_cursors'
		  and column_name = 'cursor_event_id'
		  and data_type <> 'text'
	) then
		alter table lens.event_cursors
			alter column cursor_event_id type text using cursor_event_id::text;
	end if;
end
$$;
