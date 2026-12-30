package settings

import (
	"testing"
	"time"
)

func TestBodyPolicyFreshAndStale(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	c := NewCache(60 * time.Second).WithClock(func() time.Time { return now })
	ws := "0190f0f0-0000-7000-8000-000000000001"

	if store, days := c.BodyPolicy(ws); store || days != 7 {
		t.Fatalf("missing workspace must fail closed, got store=%v days=%d", store, days)
	}
	c.Put(ws, Settings{StoreBodies: true, RetentionDays: 14}, now)
	if store, days := c.BodyPolicy(ws); !store || days != 14 {
		t.Fatalf("fresh policy wrong: store=%v days=%d", store, days)
	}
	now = now.Add(60 * time.Second)
	if store, days := c.BodyPolicy(ws); !store || days != 14 {
		t.Fatalf("exactly at TTL must still be fresh: store=%v days=%d", store, days)
	}
	now = now.Add(time.Second)
	if store, days := c.BodyPolicy(ws); store || days != 7 {
		t.Fatalf("stale policy must fail closed: store=%v days=%d", store, days)
	}
	now = now.Add(61 * time.Second) // past TTL from updatedAt regardless of clock moves
	c.Put(ws, Settings{StoreBodies: true, RetentionDays: 30}, now)
	if store, days := c.BodyPolicy(ws); !store || days != 30 {
		t.Fatalf("refreshed policy wrong: store=%v days=%d", store, days)
	}
}

func TestNormalizeRetentionAndTier(t *testing.T) {
	cases := map[int]int{-5: 7, 0: 7, 3: 7, 7: 7, 10: 7, 14: 14, 21: 7, 30: 30, 90: 30}
	for in, want := range cases {
		if got := NormalizeRetention(in); got != want {
			t.Errorf("NormalizeRetention(%d) = %d, want %d", in, got, want)
		}
	}
	if !ValidTier(0) || !ValidTier(7) || !ValidTier(14) || !ValidTier(30) || ValidTier(8) {
		t.Fatal("ValidTier mismatch")
	}
}

func TestLoadJSON(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	c := NewCache(time.Minute).WithClock(func() time.Time { return now })
	ws := "0190f0f0-0000-7000-8000-000000000001"
	if err := c.LoadJSON(`{"`+ws+`":{"store_bodies":true,"retention_days":14}}`, now); err != nil {
		t.Fatal(err)
	}
	if store, days := c.BodyPolicy(ws); !store || days != 14 {
		t.Fatalf("loaded policy wrong: store=%v days=%d", store, days)
	}
	if err := c.LoadJSON(`{"`+ws+`":{"retention_days":8}}`, now); err == nil {
		t.Fatal("expected invalid tier error")
	}
}

func TestLoadJSONSeedDoesNotExpire(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	c := NewCache(time.Minute).WithClock(func() time.Time { return now })
	ws := "0190f0f0-0000-7000-8000-000000000001"
	if err := c.LoadJSON(`{"`+ws+`":{"store_bodies":true,"retention_days":14}}`, now); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Hour)
	if store, days := c.BodyPolicy(ws); !store || days != 14 {
		t.Fatalf("env seed must not expire: store=%v days=%d", store, days)
	}
	c.Put(ws, Settings{StoreBodies: true, RetentionDays: 30}, now)
	now = now.Add(61 * time.Second)
	if store, days := c.BodyPolicy(ws); store || days != 7 {
		t.Fatalf("pushed snapshot overriding seed must expire: store=%v days=%d", store, days)
	}
}
