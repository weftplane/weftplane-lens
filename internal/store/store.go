// Package store owns the Postgres lens schema. Lens is the sole writer:
// embedded expand-only migrations applied in filename
// order, recorded in lens.schema_migrations — the core store pattern.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound reports a missing row on scoped lookups.
var ErrNotFound = errors.New("store: not found")

//go:embed schema/*.sql
var schemaFS embed.FS

// bootstrap creates the lens schema and the migrations ledger before any
// migration file runs. Multi-statement, parameter-less Exec takes the
// simple protocol in pgx v5.
const bootstrap = `create schema if not exists lens;
create table if not exists lens.schema_migrations (
	name text primary key,
	applied_at timestamptz not null default now()
);`

// Store wraps the pgx pool.
type Store struct {
	Pool *pgxpool.Pool
}

// New connects and verifies reachability.
func New(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping: %w", err)
	}
	return &Store{Pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() { s.Pool.Close() }

// Ping verifies reachability (readyz).
func (s *Store) Ping(ctx context.Context) error { return s.Pool.Ping(ctx) }

// Migrate applies embedded migrations in filename order, expand-only
// (design §9). Applied files are recorded in lens.schema_migrations; the
// DDL is idempotent so an apply-crash before the record write re-runs
// harmlessly.
func (s *Store) Migrate(ctx context.Context) error {
	if _, err := s.Pool.Exec(ctx, bootstrap); err != nil {
		return fmt.Errorf("store: bootstrap: %w", err)
	}
	entries, err := fs.Glob(schemaFS, "schema/*.sql")
	if err != nil {
		return fmt.Errorf("store: glob: %w", err)
	}
	sort.Strings(entries)
	for _, name := range entries {
		var exists bool
		if err := s.Pool.QueryRow(ctx,
			`select exists(select 1 from lens.schema_migrations where name = $1)`, name,
		).Scan(&exists); err != nil {
			return fmt.Errorf("store: check %s: %w", name, err)
		}
		if exists {
			continue
		}
		sql, err := fs.ReadFile(schemaFS, name)
		if err != nil {
			return fmt.Errorf("store: read %s: %w", name, err)
		}
		if _, err := s.Pool.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("store: apply %s: %w", name, err)
		}
		if _, err := s.Pool.Exec(ctx,
			`insert into lens.schema_migrations (name) values ($1)`, name); err != nil {
			return fmt.Errorf("store: record %s: %w", name, err)
		}
	}
	return nil
}
