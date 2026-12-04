package gateway

import (
	"net/http"
	"testing"
	"time"
)

// A 429 on the anonymous lane honors the upstream Retry-After in full (up to
// maxAnonymousQuotaCooldown), because it names the daily free-usage window that
// resets at 00:00 UTC and can be hours away. A non-quota failure still uses the
// short 8x transport ceiling.
func TestAnonymousQuotaCooldownHonorsRetryAfter(t *testing.T) {
	pool := &anonymousNodes{cooldown: time.Second, nodes: []*anonymousNode{{}}}

	// A 429 with a five-hour Retry-After must cool the exit for ~five hours,
	// not the two-minute 8x transport cap.
	pool.MarkFailure(pool.nodes[0], quotaResponse("18000"), nil)
	if remaining := time.Until(time.Unix(0, pool.nodes[0].cooldownUntil.Load())); remaining < 4*time.Hour+59*time.Minute {
		t.Fatalf("429 must honor the daily-window Retry-After, got %v", remaining)
	}

	// A non-429 failure keeps the 8x transport ceiling: a one-hour Retry-After
	// on a 403 caps at 8s (cooldown 1s × 8).
	fresh := &anonymousNodes{cooldown: time.Second, nodes: []*anonymousNode{{}}}
	fresh.MarkFailure(fresh.nodes[0], credResponse(http.StatusForbidden, "3600"), nil)
	if remaining := time.Until(time.Unix(0, fresh.nodes[0].cooldownUntil.Load())); remaining > 10*time.Second {
		t.Fatalf("non-quota Retry-After must stay under the 8x cap, got %v", remaining)
	}

	// A pathological Retry-After is bounded so an exit cannot be parked for
	// days by a single header.
	bounded := &anonymousNodes{cooldown: time.Second, nodes: []*anonymousNode{{}}}
	bounded.MarkFailure(bounded.nodes[0], quotaResponse("99999999"), nil)
	if remaining := time.Until(time.Unix(0, bounded.nodes[0].cooldownUntil.Load())); remaining > maxAnonymousQuotaCooldown+time.Minute {
		t.Fatalf("429 cooldown must cap at maxAnonymousQuotaCooldown, got %v", remaining)
	}
}

// nextQuotaProbeAt never fires before the configured cadence, never after the
// wall's reopen time, and never leaves a gap longer than maxQuotaProbeGap.
func TestNextQuotaProbeAt(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name        string
		quotaUntil  time.Time
		interval    time.Duration
		want        time.Duration
		wantAtLeast time.Duration // -1 = skip
	}{
		{"wall shorter than interval", now.Add(5 * time.Minute), 10 * time.Minute, 10 * time.Minute, -1},
		{"wall just past interval", now.Add(30 * time.Minute), 10 * time.Minute, 30 * time.Minute, -1},
		{"multi-hour wall is capped by gap", now.Add(5 * time.Hour), 10 * time.Minute, maxQuotaProbeGap, -1},
		{"wall inside gap", now.Add(90 * time.Minute), 10 * time.Minute, 90 * time.Minute, -1},
	}
	for _, tc := range cases {
		got := nextQuotaProbeAt(now, tc.quotaUntil, tc.interval)
		want := now.Add(tc.want)
		if diff := got.Sub(want); diff > time.Second || diff < -time.Second {
			t.Errorf("%s: nextQuotaProbeAt = +%v, want +%v", tc.name, got.Sub(now), tc.want)
		}
	}
}

// ClearCooldowns resets quota/cooldown state but leaves a live credential
// quarantine alone, so the operator reset never re-hammers a dead key. For the
// keys it clears it also zeroes the credential streak and any pending eviction.
func TestUpstreamClearCooldownsKeepsCredentialQuarantine(t *testing.T) {
	pool := testKeyPool(3, 10*time.Minute)
	pool.credentialQuarantine = time.Hour
	pool.MarkFailure(pool.nodes[0], quotaResponse("3600"), nil)                     // quota-walled
	pool.MarkFailure(pool.nodes[1], credResponse(http.StatusUnauthorized, ""), nil) // quarantined
	pool.MarkFailure(pool.nodes[2], quotaResponse("1800"), nil)                     // quota-walled
	// A near-death key (streak one short of eviction) that is not currently
	// quarantined must be reset cleanly, never evicted right after a reset.
	pool.nodes[0].credStreak.Store(4)
	pool.nodes[0].evictAt.Store(time.Now().Add(time.Hour).UnixNano())
	// A quarantined key keeps its streak untouched.
	pool.nodes[1].credStreak.Store(3)

	if cleared := pool.ClearCooldowns(); cleared != 2 {
		t.Fatalf("ClearCooldowns = %d, want 2 (the quarantined key stays)", cleared)
	}
	for _, i := range []int{0, 2} {
		n := pool.nodes[i]
		if n.quotaUntil.Load() != 0 || n.cooldownUntil.Load() != 0 {
			t.Fatalf("node %d must be cleared", i)
		}
		if n.credStreak.Load() != 0 || n.evictAt.Load() != 0 {
			t.Fatalf("node %d streak/eviction must be reset, got streak=%d evictAt=%d", i, n.credStreak.Load(), n.evictAt.Load())
		}
	}
	if q := pool.nodes[1]; q.credUntil.Load() == 0 || q.cooldownUntil.Load() == 0 {
		t.Fatal("the quarantined key must keep its quarantine")
	}
	if pool.nodes[1].credStreak.Load() != 3 {
		t.Fatalf("the quarantined key must keep its streak, got %d", pool.nodes[1].credStreak.Load())
	}
}

// ClearCooldowns resets every anonymous exit's cooldown and closes the lane
// breaker so the lane re-admits traffic immediately.
func TestAnonymousClearCooldowns(t *testing.T) {
	pool := &anonymousNodes{cooldown: time.Second, backoff: anonymousBackoff{threshold: 1}}
	for i := 0; i < 3; i++ {
		pool.nodes = append(pool.nodes, &anonymousNode{})
		pool.MarkFailure(pool.nodes[i], quotaResponse("3600"), nil)
	}
	// Trip the breaker as a wall would.
	pool.breakerUntil.Store(time.Now().Add(time.Hour).UnixNano())
	pool.breakerStrikes.Store(2)
	pool.consecutive.Store(3)

	if cleared := pool.ClearCooldowns(); cleared != 3 {
		t.Fatalf("ClearCooldowns = %d, want 3", cleared)
	}
	for i, node := range pool.nodes {
		if node.cooldownUntil.Load() != 0 || node.failures.Load() != 0 {
			t.Fatalf("exit %d must be cleared", i)
		}
	}
	if pool.breakerUntil.Load() != 0 || pool.breakerStrikes.Load() != 0 || pool.consecutive.Load() != 0 {
		t.Fatal("the lane breaker and strike history must be cleared")
	}
}
