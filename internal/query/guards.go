package query

import "sync"

// Query guards (§5.4): per-query row limits, result-size cap (enforced
// in the store scans), and the per-workspace concurrency limiter here.
// The limiter is per-pod — the dev shape; multi-pod true quota is future
// work (same item as core's rate limiting). The 429 body
// names its dimension truthfully.
const (
	DefaultPageSize = 100
	MaxPageSize     = 1000
	MaxRowsPerQuery = 50_000
	MaxBuckets      = 10_000
	MaxConcurrent   = 10
)

// ErrBudget is the §5.4 429 problem type; the quota dimension travels in
// the detail, never the type.
const ErrBudget = "https://weftplane.io/problems/telemetry-query-budget-exceeded"

// traceIDShape accepts the OTLP 16-byte trace id (32 hex chars) and the
// legacy uuid shape used by pre-OTLP rows and existing callers.
func traceIDShape(s string) bool {
	if len(s) == 32 {
		for i := 0; i < len(s); i++ {
			c := s[i]
			if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
				return false
			}
		}
		return true
	}
	return uuidShape(s)
}

// ConcurrencyLimiter caps in-flight queries per workspace, per pod.
type ConcurrencyLimiter struct {
	mu  sync.Mutex
	now map[string]int
	max int
}

func NewConcurrencyLimiter(max int) *ConcurrencyLimiter {
	return &ConcurrencyLimiter{now: map[string]int{}, max: max}
}

// Acquire takes one slot for the workspace; ok is false when the
// workspace is already at the cap (the caller maps that to the budget
// 429). The returned release function is always safe to call.
func (l *ConcurrencyLimiter) Acquire(workspace string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.now[workspace] >= l.max {
		noop := func() {}
		return noop, false
	}
	l.now[workspace]++
	ws := workspace
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.now[ws] > 0 {
			l.now[ws]--
		}
	}, true
}
