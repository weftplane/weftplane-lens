-- 005 grants ALL TABLES to lens_writer, which also covers the
-- non-updatable token_usage projection view. Revoke its DML grants here
-- too so installs that recorded 005 before this correction converge.
revoke insert, update, delete on lens.token_usage from lens_writer;
