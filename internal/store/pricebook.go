package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrPriceValidation = errors.New("store: invalid price entry")
	ErrPriceConflict   = errors.New("store: price entry conflicts with an existing effective range")
)

// PriceInput is a new effective-dated price-book entry. A nil ValidTo
// inserts an open-ended entry (the normal case); a non-nil ValidTo creates
// a bounded entry and future entries may start at its boundary.
type PriceInput struct {
	Provider      string
	Model         string
	Unit          string
	MicrosPerUnit int64
	Currency      string
	ValidFrom     time.Time
	ValidTo       *time.Time
}

// PriceEntry is one effective-dated price-book row. ValidTo nil means the
// entry is current (Postgres 'infinity').
type PriceEntry struct {
	ID            int64
	Provider      string
	Model         string
	Unit          string
	MicrosPerUnit int64
	Currency      string
	ValidFrom     time.Time
	ValidTo       *time.Time
	CreatedAt     time.Time
}

// PriceQuery filters ListPriceEntries; AsOf selects effective rows only.
type PriceQuery struct {
	Provider, Model, Unit string
	AsOf                  *time.Time
	Limit                 int
	After                 *Keyset
}

func validatePriceInput(in *PriceInput) error {
	if strings.TrimSpace(in.Provider) == "" || strings.TrimSpace(in.Model) == "" {
		return fmt.Errorf("%w: provider and model are required", ErrPriceValidation)
	}
	switch in.Unit {
	case "input_token", "output_token", "request":
	default:
		return fmt.Errorf("%w: unit must be input_token, output_token, or request", ErrPriceValidation)
	}
	if in.MicrosPerUnit < 0 {
		return fmt.Errorf("%w: micros_per_unit must be >= 0", ErrPriceValidation)
	}
	if in.Currency == "" {
		in.Currency = "USD"
	}
	in.Currency = strings.ToUpper(in.Currency)
	if len(in.Currency) != 3 {
		return fmt.Errorf("%w: currency must be an ISO-4217 code", ErrPriceValidation)
	}
	if in.ValidFrom.IsZero() {
		return fmt.Errorf("%w: valid_from is required", ErrPriceValidation)
	}
	if in.ValidTo != nil && !in.ValidTo.After(in.ValidFrom) {
		return fmt.Errorf("%w: valid_to must be after valid_from", ErrPriceValidation)
	}
	return nil
}

// PutPriceEntry inserts an effective-dated entry. New entries must be
// monotonic (valid_from later than every existing row for the key) and
// non-overlapping. Superseding writes valid_to on the prior current row
// and inserts the new entry in one transaction under a per-key advisory
// lock. History is never rewritten.
func (s *Store) PutPriceEntry(ctx context.Context, in PriceInput) (PriceEntry, error) {
	if err := validatePriceInput(&in); err != nil {
		return PriceEntry{}, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return PriceEntry{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	lockKey := in.Provider + "\x1f" + in.Model + "\x1f" + in.Unit
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1, 0))`, lockKey); err != nil {
		return PriceEntry{}, err
	}

	var newer bool
	if err := tx.QueryRow(ctx, `select exists(
		select 1 from lens.price_book
		where provider = $1 and model = $2 and unit = $3 and valid_from >= $4
	)`, in.Provider, in.Model, in.Unit, in.ValidFrom).Scan(&newer); err != nil {
		return PriceEntry{}, err
	}
	if newer {
		return PriceEntry{}, fmt.Errorf("%w: valid_from must be later than existing entries for %s/%s/%s",
			ErrPriceConflict, in.Provider, in.Model, in.Unit)
	}

	var diffCurrency bool
	if err := tx.QueryRow(ctx, `select exists(
		select 1 from lens.price_book
		where provider = $1 and model = $2 and currency <> $3
	)`, in.Provider, in.Model, in.Currency).Scan(&diffCurrency); err != nil {
		return PriceEntry{}, err
	}
	if diffCurrency {
		return PriceEntry{}, fmt.Errorf("%w: currency must match existing entries for %s/%s",
			ErrPriceConflict, in.Provider, in.Model)
	}

	newTo := "infinity"
	if in.ValidTo != nil {
		newTo = in.ValidTo.UTC().Format(time.RFC3339Nano)
	}
	var overlap bool
	if err := tx.QueryRow(ctx, `select exists(
		select 1 from lens.price_book
		where provider = $1 and model = $2 and unit = $3
			and valid_from < $4::timestamptz
			and (
				valid_from >= $5::timestamptz
				or (valid_to <> 'infinity' and valid_to > $5::timestamptz)
			)
	)`, in.Provider, in.Model, in.Unit, newTo, in.ValidFrom).Scan(&overlap); err != nil {
		return PriceEntry{}, err
	}
	if overlap {
		return PriceEntry{}, fmt.Errorf("%w: effective range overlaps an existing entry", ErrPriceConflict)
	}

	if _, err := tx.Exec(ctx, `update lens.price_book
		set valid_to = $4
		where provider = $1 and model = $2 and unit = $3
			and valid_to = 'infinity' and valid_from < $4`,
		in.Provider, in.Model, in.Unit, in.ValidFrom); err != nil {
		return PriceEntry{}, err
	}

	var e PriceEntry
	err = tx.QueryRow(ctx, `insert into lens.price_book
			(provider, model, unit, micros_per_unit, currency, valid_from, valid_to)
		values ($1, $2, $3, $4, $5, $6, $7::timestamptz)
		returning id, provider, model, unit, micros_per_unit, currency, valid_from,
			case when valid_to = 'infinity' then null else valid_to end, created_at`,
		in.Provider, in.Model, in.Unit, in.MicrosPerUnit, in.Currency, in.ValidFrom, newTo,
	).Scan(&e.ID, &e.Provider, &e.Model, &e.Unit, &e.MicrosPerUnit, &e.Currency,
		&e.ValidFrom, &e.ValidTo, &e.CreatedAt)
	if err != nil {
		return PriceEntry{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return PriceEntry{}, err
	}
	return e, nil
}

// ListPriceEntries reads price-book rows ordered by (valid_from, id) with
// keyset pagination and an optional as-of filter.
func (s *Store) ListPriceEntries(ctx context.Context, q PriceQuery) ([]PriceEntry, error) {
	w := &whereBuilder{}
	if q.Provider != "" {
		w.add("provider = $%d", q.Provider)
	}
	if q.Model != "" {
		w.add("model = $%d", q.Model)
	}
	if q.Unit != "" {
		w.add("unit = $%d", q.Unit)
	}
	if q.AsOf != nil {
		w.add("valid_from <= $%d::timestamptz", *q.AsOf)
		w.add("valid_to > $%d::timestamptz", *q.AsOf)
	}
	if q.After != nil {
		w.addN("(valid_from, id) > ($%d::timestamptz, $%d)", q.After.TS, q.After.ID)
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	sql := `select id, provider, model, unit, micros_per_unit, currency, valid_from,
		case when valid_to = 'infinity' then null else valid_to end, created_at
		from lens.price_book where ` + w.where() +
		` order by valid_from, id limit ` + strconv.Itoa(limit)
	return read(ctx, s, sql, w.args, func(rows pgx.Rows) (PriceEntry, int, error) {
		var e PriceEntry
		err := rows.Scan(&e.ID, &e.Provider, &e.Model, &e.Unit, &e.MicrosPerUnit,
			&e.Currency, &e.ValidFrom, &e.ValidTo, &e.CreatedAt)
		return e, 0, err
	})
}

// resolveUsagePrice fills CostMicros/CostCurrency/PriceTableVersion from
// the price_book entry effective at EventTime when the producer did not
// supply cost. No matching entries leave the record unpriced (nil cost).
func resolveUsagePrice(ctx context.Context, tx pgx.Tx, r *UsageRow) error {
	if r.CostMicros != nil {
		return nil
	}
	rows, err := tx.Query(ctx, `select id, unit, micros_per_unit, currency
		from lens.price_book
		where provider = $1 and model = $2 and valid_from <= $3 and valid_to > $3
		order by id`, r.Provider, r.Model, r.EventTime)
	if err != nil {
		return err
	}
	defer rows.Close()
	var (
		total    int64
		currency string
		version  int32
		found    bool
	)
	requestCount := int64(1)
	if r.Aggregate && r.AggregateRequests > requestCount {
		requestCount = r.AggregateRequests
	}
	for rows.Next() {
		var (
			id    int64
			unit  string
			micro int64
			cur   string
		)
		if err := rows.Scan(&id, &unit, &micro, &cur); err != nil {
			return err
		}
		if !found {
			currency = cur
		}
		switch unit {
		case "input_token":
			total += micro * r.TokensIn
		case "output_token":
			total += micro * r.TokensOut
		case "request":
			total += micro * requestCount
		}
		if id > int64(version) {
			version = int32(id)
		}
		found = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !found {
		return nil
	}
	r.CostMicros = &total
	r.CostCurrency = &currency
	r.PriceTableVersion = &version
	return nil
}
