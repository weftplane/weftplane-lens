// Package quota implements the in-process ingest quota gate (design-lens
// §7.5): token buckets per cluster (spans/s and bytes/s) and per workspace
// (spans/s), per pod, with a 2x burst multiplier. Excess is refused with an
// RFC 9457 429 / gRPC RESOURCE_EXHAUSTED and Retry-After.
package quota

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config mirrors the chart's quotas values. A zero rate disables that
// dimension.
type Config struct {
	ClusterSpansPerSec   float64
	ClusterBytesPerSec   float64
	WorkspaceSpansPerSec float64
	BurstMultiplier      float64
}

func DefaultConfig() Config {
	return Config{
		ClusterSpansPerSec:   2000,
		ClusterBytesPerSec:   8 << 20,
		WorkspaceSpansPerSec: 5000,
		BurstMultiplier:      2,
	}
}

// ConfigFromEnv parses optional LENS_QUOTA_* overrides; unset variables
// keep defaults. Malformed or negative values are startup errors.
func ConfigFromEnv(getenv func(string) string) (Config, error) {
	cfg := DefaultConfig()
	parse := func(name string, dst *float64) error {
		raw := strings.TrimSpace(getenv(name))
		if raw == "" {
			return nil
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%s: invalid number %q", name, raw)
		}
		if v < 0 {
			return fmt.Errorf("%s: must be >= 0", name)
		}
		*dst = v
		return nil
	}
	if err := parse("LENS_QUOTA_CLUSTER_SPANS_PER_SEC", &cfg.ClusterSpansPerSec); err != nil {
		return Config{}, err
	}
	if err := parse("LENS_QUOTA_CLUSTER_BYTES_PER_SEC", &cfg.ClusterBytesPerSec); err != nil {
		return Config{}, err
	}
	if err := parse("LENS_QUOTA_WORKSPACE_SPANS_PER_SEC", &cfg.WorkspaceSpansPerSec); err != nil {
		return Config{}, err
	}
	if err := parse("LENS_QUOTA_BURST_MULTIPLIER", &cfg.BurstMultiplier); err != nil {
		return Config{}, err
	}
	if cfg.BurstMultiplier < 1 {
		return Config{}, fmt.Errorf("LENS_QUOTA_BURST_MULTIPLIER: must be >= 1")
	}
	return cfg, nil
}

// Decision is the outcome of a quota check. Scope is the exceeded
// dimension (cluster_spans, cluster_bytes, workspace_spans).
type Decision struct {
	Allowed    bool
	Scope      string
	RetryAfter time.Duration
}

// Request is one unit charged to the limiter: a single export or one
// usage-v1 record.
type Request struct {
	Cluster   string
	Workspace string
	Spans     int64
	Bytes     int64
}

type bucket struct {
	tokens float64
	last   time.Time
}

// Limiter is concurrency-safe; buckets are per process (documented
// x-replicas math).
type Limiter struct {
	mu      sync.Mutex
	cfg     Config
	now     func() time.Time
	buckets map[string]*bucket
}

const (
	maxBuckets = 50_000
	bucketTTL  = 10 * time.Minute
)

func New(cfg Config, now func() time.Time) *Limiter {
	if now == nil {
		now = time.Now
	}
	return &Limiter{cfg: cfg, now: now, buckets: make(map[string]*bucket)}
}

func (l *Limiter) Config() Config { return l.cfg }

type spec struct {
	scope string
	key   string
	rate  float64
	need  float64
}

// Allow charges one request atomically across all applicable dimensions.
func (l *Limiter) Allow(req Request) Decision {
	return l.AllowBatch([]Request{req})
}

// AllowBatch checks and charges all requests atomically: either every
// dimension has enough tokens and all are consumed, or nothing is consumed.
func (l *Limiter) AllowBatch(reqs []Request) Decision {
	if l == nil || len(reqs) == 0 {
		return Decision{Allowed: true}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()

	clusterSpans := map[string]float64{}
	clusterBytes := map[string]float64{}
	workspaceSpans := map[string]float64{}
	for _, r := range reqs {
		if r.Cluster != "" {
			if r.Spans > 0 {
				clusterSpans[r.Cluster] += float64(r.Spans)
			}
			if r.Bytes > 0 {
				clusterBytes[r.Cluster] += float64(r.Bytes)
			}
		}
		if r.Workspace != "" && r.Spans > 0 {
			workspaceSpans[r.Workspace] += float64(r.Spans)
		}
	}

	var specs []spec
	for _, k := range sortedKeys(clusterSpans) {
		specs = append(specs, spec{scope: "cluster_spans", key: "cs:" + k, rate: l.cfg.ClusterSpansPerSec, need: clusterSpans[k]})
	}
	for _, k := range sortedKeys(clusterBytes) {
		specs = append(specs, spec{scope: "cluster_bytes", key: "cb:" + k, rate: l.cfg.ClusterBytesPerSec, need: clusterBytes[k]})
	}
	for _, k := range sortedKeys(workspaceSpans) {
		specs = append(specs, spec{scope: "workspace_spans", key: "ws:" + k, rate: l.cfg.WorkspaceSpansPerSec, need: workspaceSpans[k]})
	}

	type evaluated struct {
		b    *bucket
		spec spec
		rate float64
	}
	var ready []evaluated
	var deny Decision
	for _, sp := range specs {
		if sp.rate <= 0 || sp.need <= 0 {
			continue
		}
		burst := sp.rate * l.cfg.BurstMultiplier
		b := l.buckets[sp.key]
		if b == nil {
			l.maybeEvict(now)
			b = &bucket{tokens: burst, last: now}
			l.buckets[sp.key] = b
		} else if now.After(b.last) {
			b.tokens = math.Min(burst, b.tokens+now.Sub(b.last).Seconds()*sp.rate)
			b.last = now
		} else {
			// Clock moved backwards or same instant: never mint tokens.
			b.tokens = math.Min(burst, b.tokens)
		}
		if sp.need > b.tokens {
			retry := retryAfter(sp.need-b.tokens, sp.rate)
			if deny.Scope == "" || retry > deny.RetryAfter {
				deny = Decision{Allowed: false, Scope: sp.scope, RetryAfter: retry}
			}
			continue
		}
		ready = append(ready, evaluated{b: b, spec: sp, rate: sp.rate})
	}
	if deny.Scope != "" {
		return deny
	}
	for _, e := range ready {
		e.b.tokens -= e.spec.need
	}
	return Decision{Allowed: true}
}

func retryAfter(deficit, rate float64) time.Duration {
	if deficit <= 0 || rate <= 0 {
		return time.Second
	}
	sec := deficit / rate
	if sec < 1 {
		sec = 1
	}
	return time.Duration(math.Ceil(sec)) * time.Second
}

// RetryAfterSeconds returns the Retry-After header value (at least 1).
func RetryAfterSeconds(d time.Duration) int {
	s := int(math.Ceil(d.Seconds()))
	if s < 1 {
		return 1
	}
	return s
}

func (l *Limiter) maybeEvict(now time.Time) {
	if len(l.buckets) < maxBuckets {
		return
	}
	for k, b := range l.buckets {
		if now.Sub(b.last) > bucketTTL {
			delete(l.buckets, k)
		}
	}
	if len(l.buckets) < maxBuckets {
		return
	}
	// Still at the cap: drop the least-recently-used quarter.
	type pair struct {
		key  string
		last time.Time
	}
	pairs := make([]pair, 0, len(l.buckets))
	for k, b := range l.buckets {
		pairs = append(pairs, pair{k, b.last})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].last.Before(pairs[j].last) })
	drop := len(pairs) / 4
	if drop == 0 {
		drop = 1
	}
	for i := 0; i < drop; i++ {
		delete(l.buckets, pairs[i].key)
	}
}

func sortedKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
