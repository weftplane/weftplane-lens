package query

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	lensv1 "github.com/weftplane/weftplane-lens/internal/query/lensv1"
	"github.com/weftplane/weftplane-lens/internal/store"
)

func requirePlatform(ctx context.Context) *connect.Error {
	p := principal(ctx)
	if p == nil {
		return connect.NewError(connect.CodeUnauthenticated, errors.New(errUnauthorized))
	}
	if !p.Platform {
		return scopeDenied()
	}
	return nil
}

func priceEntryToProto(e *store.PriceEntry) *lensv1.PriceEntry {
	out := &lensv1.PriceEntry{
		Id:            e.ID,
		Provider:      e.Provider,
		Model:         e.Model,
		Unit:          e.Unit,
		MicrosPerUnit: e.MicrosPerUnit,
		Currency:      e.Currency,
		ValidFrom:     timestamppb.New(e.ValidFrom),
		CreatedAt:     timestamppb.New(e.CreatedAt),
	}
	if e.ValidTo != nil {
		out.ValidTo = timestamppb.New(*e.ValidTo)
	}
	return out
}

func validPriceUnit(unit string) bool {
	switch unit {
	case "input_token", "output_token", "request":
		return true
	}
	return false
}

// PutPriceEntry manages the effective-dated price book (§5.6). Only
// platform-admin principals may write; history is append-only.
func (s *Service) PutPriceEntry(ctx context.Context, req *connect.Request[lensv1.PutPriceEntryRequest]) (*connect.Response[lensv1.PutPriceEntryResponse], error) {
	if cerr := requirePlatform(ctx); cerr != nil {
		return nil, cerr
	}
	r := req.Msg
	in := store.PriceInput{
		Provider:      r.GetProvider(),
		Model:         r.GetModel(),
		Unit:          r.GetUnit(),
		MicrosPerUnit: r.GetMicrosPerUnit(),
		Currency:      r.GetCurrency(),
	}
	if r.GetValidFrom() != nil {
		in.ValidFrom = r.GetValidFrom().AsTime().UTC()
	}
	if r.GetValidTo() != nil {
		t := r.GetValidTo().AsTime().UTC()
		in.ValidTo = &t
	}
	entry, err := s.store.PutPriceEntry(ctx, in)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrPriceValidation):
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPriceInvalid))
		case errors.Is(err, store.ErrPriceConflict):
			return nil, connect.NewError(connect.CodeAlreadyExists, errors.New(errPriceConflict))
		default:
			return nil, storeError(err)
		}
	}
	return connect.NewResponse(&lensv1.PutPriceEntryResponse{Entry: priceEntryToProto(&entry)}), nil
}

// ListPriceEntries lists price-book rows ordered by (valid_from, id) with
// an optional as-of filter selecting the effective row.
func (s *Service) ListPriceEntries(ctx context.Context, req *connect.Request[lensv1.ListPriceEntriesRequest]) (*connect.Response[lensv1.ListPriceEntriesResponse], error) {
	if cerr := requirePlatform(ctx); cerr != nil {
		return nil, cerr
	}
	r := req.Msg
	if r.GetUnit() != "" && !validPriceUnit(r.GetUnit()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New(errPriceInvalid))
	}
	var asOf *time.Time
	asOfBound := ""
	if r.GetAsOf() != nil {
		t := r.GetAsOf().AsTime().UTC()
		asOf = &t
		asOfBound = t.Format(time.RFC3339Nano)
	}
	bind := cursorBinding(r.GetProvider(), r.GetModel(), r.GetUnit(), asOfBound)
	q := store.PriceQuery{
		Provider: r.GetProvider(),
		Model:    r.GetModel(),
		Unit:     r.GetUnit(),
		AsOf:     asOf,
		Limit:    clampPageSize(r.GetPageSize()) + 1,
	}
	if r.GetPageToken() != "" {
		ks, err := s.codec.Decode("price-entries", r.GetPageToken(), bind, timeNow())
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		q.After = &ks
	}
	entries, err := s.store.ListPriceEntries(ctx, q)
	if err != nil {
		return nil, storeError(err)
	}
	out := &lensv1.ListPriceEntriesResponse{}
	n := clampPageSize(r.GetPageSize())
	if len(entries) > n {
		last := entries[n-1]
		entries = entries[:n]
		out.NextPageToken = s.codec.Encode("price-entries", bind, last.ValidFrom, last.ID, "")
	}
	out.Entries = make([]*lensv1.PriceEntry, 0, len(entries))
	for i := range entries {
		out.Entries = append(out.Entries, priceEntryToProto(&entries[i]))
	}
	return connect.NewResponse(out), nil
}
