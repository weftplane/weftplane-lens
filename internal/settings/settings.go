// Package settings holds the cached workspace telemetry-settings snapshot
// (design-lens §4.3): store_bodies opt-in plus the 7/14/30-day body
// retention tier. Entries are pushed by Core; a lookup older than the
// 60 s staleness bound fails closed and increments lens_settings_stale_total.
package settings

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/weftplane/weftplane-lens/internal/metrics"
)

const DefaultTTL = 60 * time.Second

// Settings is one workspace's telemetry storage policy.
type Settings struct {
	StoreBodies   bool `json:"store_bodies"`
	RetentionDays int  `json:"retention_days"`
}

type entry struct {
	settings  Settings
	updatedAt time.Time
	static    bool
}

// Cache is a concurrency-safe freshness-bounded snapshot.
type Cache struct {
	mu      sync.RWMutex
	ttl     time.Duration
	now     func() time.Time
	entries map[string]entry
}

func NewCache(ttl time.Duration) *Cache {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Cache{ttl: ttl, now: time.Now, entries: make(map[string]entry)}
}

// WithClock replaces the clock (tests).
func (c *Cache) WithClock(now func() time.Time) *Cache {
	c.mu.Lock()
	c.now = now
	c.mu.Unlock()
	return c
}

// Put records a fresh pushed snapshot for workspace at the supplied time.
func (c *Cache) Put(workspace string, s Settings, at time.Time) {
	c.put(workspace, s, at, false)
}

func (c *Cache) put(workspace string, s Settings, at time.Time, static bool) {
	if at.IsZero() {
		at = c.now()
	}
	s.RetentionDays = NormalizeRetention(s.RetentionDays)
	c.mu.Lock()
	c.entries[workspace] = entry{settings: s, updatedAt: at, static: static}
	c.mu.Unlock()
}

// BodyPolicy returns the body-storage decision for workspace. Missing
// entries and stale dynamic snapshots fail closed: (false, 7). Env-seeded
// entries loaded by LoadJSON are configuration, not snapshots, and do not
// expire until a pushed snapshot overrides them.
func (c *Cache) BodyPolicy(workspace string) (storeBodies bool, retentionDays int) {
	now := c.now()
	c.mu.RLock()
	e, ok := c.entries[workspace]
	c.mu.RUnlock()
	if !ok {
		return false, 7
	}
	if !e.static && now.Sub(e.updatedAt) > c.ttl {
		metrics.SettingsStale.Inc()
		return false, 7
	}
	return e.settings.StoreBodies, NormalizeRetention(e.settings.RetentionDays)
}

// NormalizeRetention maps any value onto the supported 7/14/30 tiers.
func NormalizeRetention(days int) int {
	switch {
	case days <= 0:
		return 7
	case days < 7:
		return 7
	case days > 30:
		return 30
	case days == 14 || days == 30:
		return days
	case days == 7:
		return 7
	default:
		return 7
	}
}

// ValidTier reports whether days is acceptable on the push API. Zero means
// "use the default tier".
func ValidTier(days int) bool {
	return days == 0 || days == 7 || days == 14 || days == 30
}

// LoadJSON seeds the cache from a JSON object keyed by workspace id. Seeded
// entries are static configuration and remain valid until overridden by a
// pushed snapshot:
//
//	{"<workspace-uuid>": {"store_bodies": true, "retention_days": 14}}
func (c *Cache) LoadJSON(raw string, at time.Time) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var parsed map[string]Settings
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return fmt.Errorf("workspace settings JSON: %w", err)
	}
	for ws, s := range parsed {
		if strings.TrimSpace(ws) == "" {
			return fmt.Errorf("workspace settings: empty workspace id")
		}
		if !ValidTier(s.RetentionDays) {
			return fmt.Errorf("workspace settings: %s retention_days must be 7, 14, or 30", ws)
		}
		c.put(ws, s, at, true)
	}
	return nil
}
