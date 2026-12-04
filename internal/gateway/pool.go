package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	rand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/httpx"
)

// proxyTransport is one configured proxy route, or "direct", with its own HTTP
// clients: client for regular traffic and bun for the free-model traffic that
// goes out disguised as the Bun runtime (see Gateway.inferenceClient). pool
// marks a rotating proxy pool entry (#pool or pool+), whose health is never
// tracked. healthy is cleared by proxy-route failures and set again by
// upstream HTTP responses (see syncProxyResult) or a passing health check;
// checking claims the single health check allowed in flight.
type proxyTransport struct {
	index        int
	name         string
	pool         bool
	client       *http.Client
	bun          *http.Client
	healthy      atomic.Bool
	checking     atomic.Bool
	blockedUntil atomic.Int64
	// tpAccountID marks a TetherPool-bound proxy (set at build from the
	// provision snapshot); empty for the statically configured spares. It is
	// the account an exit-failure rebind re-acquires.
	tpAccountID string
	// rebindFiredAt spaces this proxy's exit-failure rebind reports at least
	// tetherpool.rebind_min_interval_seconds apart.
	rebindFiredAt atomic.Int64
}

// proxyTransports holds every configured proxy route, indexed by
// proxyTransport.index, shared by the key and anonymous node pools.
type proxyTransports struct {
	items []*proxyTransport
}

// blocked reports whether this exit is under the free tier's IP abuse block.
func (t *proxyTransport) blocked(now time.Time) bool {
	if t == nil {
		return false
	}
	return t.blockedUntil.Load() > now.UnixNano()
}

// markBlocked keeps this exit out of the anonymous cursor until until. The
// block is a property of the egress IP, so it is never cleared by a response
// from the same exit: only another exit can serve traffic in the meantime.
func (t *proxyTransport) markBlocked(until time.Time) {
	if t == nil {
		return
	}
	t.blockedUntil.Store(until.UnixNano())
}

// anonymousNodes gives the shared OpenCode "public" credential an independent
// cooldown per proxy. Unlike key nodes, anonymous nodes are never rebound:
// changing proxy is the failover mechanism because Zen rate-limits them by IP.
type anonymousNodes struct {
	nodes    []*anonymousNode
	next     atomic.Uint64
	cooldown time.Duration
	hasPool  bool
	// breaker stops the whole lane after repeated failures or when every
	// exit is under the free tier's IP block: the lane then pauses for
	// backoff.base, doubling every further trip (one strike per trip) up to
	// backoff.max. A success closes the breaker. probing marks the single
	// half-open attempt allowed after the window expires.
	backoff        anonymousBackoff
	breakerUntil   atomic.Int64
	breakerStrikes atomic.Int32
	consecutive    atomic.Int32
	probing        atomic.Bool
}

type anonymousBackoff struct {
	threshold int32
	base      time.Duration
	max       time.Duration
}

type anonymousNode struct {
	proxy         *proxyTransport
	failures      atomic.Uint32
	cooldownUntil atomic.Int64
}

// anonymousCursor walks the anonymous nodes for one request from start;
// offset counts the positions visited so far and used marks the nodes the
// first pass or the fallback of Next has already returned.
type anonymousCursor struct {
	pool   *anonymousNodes
	start  int
	offset int
	used   []bool
}

// anonymousPool builds one anonymous node per proxy transport, or an empty
// pool when the anonymous tier is disabled.
func anonymousPool(enabled bool, transports *proxyTransports, cooldown time.Duration, backoff anonymousBackoff) *anonymousNodes {
	pool := &anonymousNodes{cooldown: cooldown, backoff: backoff}
	if !enabled || transports == nil {
		return pool
	}
	pool.nodes = make([]*anonymousNode, 0, len(transports.items))
	for _, proxy := range transports.items {
		if proxy.pool {
			pool.hasPool = true
		}
		pool.nodes = append(pool.nodes, &anonymousNode{proxy: proxy})
	}
	return pool
}

func (p *anonymousNodes) Len() int {
	if p == nil {
		return 0
	}
	return len(p.nodes)
}

// blockedExits reports whether every configured exit is currently under the
// free tier's IP block, so no exit can serve the request.
func (p *anonymousNodes) blockedExits(now time.Time) bool {
	if p == nil || len(p.nodes) == 0 {
		return false
	}
	for _, node := range p.nodes {
		if node.proxy != nil && !node.proxy.blocked(now) {
			return false
		}
	}
	return true
}

// HasPool reports whether any node uses a rotating proxy pool (#pool), which
// lets callers make more attempts than there are nodes.
func (p *anonymousNodes) HasPool() bool {
	return p != nil && p.hasPool
}

// CursorFor returns a cursor whose first node is stable for a non-empty
// affinity key, keeping a conversation on one exit; an empty affinity rotates
// the starting node round-robin.
func (p *anonymousNodes) CursorFor(affinity string) anonymousCursor {
	if p == nil || len(p.nodes) == 0 {
		return anonymousCursor{pool: p}
	}
	start := 0
	if affinity == "" {
		start = int((p.next.Add(1) - 1) % uint64(len(p.nodes)))
	} else {
		hash := fnv.New64a()
		_, _ = hash.Write([]byte(affinity))
		start = int(hash.Sum64() % uint64(len(p.nodes)))
	}
	return anonymousCursor{pool: p, start: start}
}

// AllowAttempt reports whether an anonymous attempt may run. An open breaker
// refuses every attempt. Once its window expires, exactly one caller wins the
// half-open probe, so the lane is not flooded before it is known to work
// again; every winner must release the probe through NoteSuccess, NoteFailure,
// NoteNeutral or ReleaseProbe.
func (p *anonymousNodes) AllowAttempt() bool {
	if p == nil || p.backoff.threshold < 1 {
		return true
	}
	until := p.breakerUntil.Load()
	if until == 0 {
		return true
	}
	if time.Now().UnixNano() < until {
		return false
	}
	return p.probing.CompareAndSwap(false, true)
}

// Open reports whether the breaker currently holds the lane shut. A half-open
// breaker whose window has expired reports false: the lane is being probed.
func (p *anonymousNodes) Open() bool {
	if p == nil {
		return false
	}
	until := p.breakerUntil.Load()
	return until != 0 && time.Now().UnixNano() < until
}

// ReleaseProbe returns an unused half-open probe slot. It is safe to call
// after any outcome has already closed or reopened the breaker.
func (p *anonymousNodes) ReleaseProbe() {
	if p == nil {
		return
	}
	p.probing.Store(false)
}

// NoteSuccess closes the breaker and forgets the strikes.
func (p *anonymousNodes) NoteSuccess() {
	if p == nil {
		return
	}
	p.consecutive.Store(0)
	p.breakerStrikes.Store(0)
	p.breakerUntil.Store(0)
	p.probing.Store(false)
}

// NoteNeutral releases a half-open probe and closes the breaker without
// counting a strike. It is used when the upstream answered the lane but
// rejected the request itself (for example a context-length 400): the lane is
// reachable, so it should not stay paused, and the request is not evidence of
// an upstream outage.
func (p *anonymousNodes) NoteNeutral() {
	if p == nil {
		return
	}
	p.consecutive.Store(0)
	p.breakerUntil.Store(0)
	p.probing.Store(false)
}

// NoteFailure records one failed attempt. It reports the pause window when the
// consecutive-failure threshold trips the breaker. A failure during the
// half-open probe reopens the breaker immediately with the next, longer window
// instead of waiting for another threshold's worth of traffic.
func (p *anonymousNodes) NoteFailure() (time.Duration, bool) {
	if p == nil || p.backoff.threshold < 1 {
		return 0, false
	}
	now := time.Now().UnixNano()
	until := p.breakerUntil.Load()
	if p.probing.Load() || (until != 0 && now >= until) {
		return p.trip()
	}
	if p.consecutive.Add(1) < p.backoff.threshold {
		return 0, false
	}
	return p.trip()
}

// ForceOpen trips the breaker immediately. The anonymous walk calls it when
// every exit is under the free tier's IP block: another request cannot reach a
// working exit, and probing would only extend the penalty.
func (p *anonymousNodes) ForceOpen() (time.Duration, bool) {
	if p == nil || p.backoff.threshold < 1 {
		return 0, false
	}
	return p.trip()
}

// trip opens the breaker for the next backoff window and returns it.
func (p *anonymousNodes) trip() (time.Duration, bool) {
	p.consecutive.Store(0)
	strike := p.breakerStrikes.Add(1)
	pause := p.backoff.base << min(strike-1, 30)
	if pause > p.backoff.max || pause <= 0 {
		pause = p.backoff.max
	}
	p.breakerUntil.Store(time.Now().Add(pause).UnixNano())
	p.probing.Store(false)
	return pause, true
}

// Next returns the next node to try. Its first pass visits every node once
// from the cursor's start and returns each healthy, non-cooling static proxy
// and each rotating proxy-pool transport (#pool) it reaches, so healthy nodes
// are tried first. When the pool contains #pool transports, Next then keeps
// cycling through only those, so retry.max_attempts can draw a fresh upstream
// connection (and new exit IP) on every attempt. Otherwise it falls back to
// the nodes this cursor has not returned yet, healthy ones first and, among
// those, the one whose cooldown expires earliest, and returns nil only once
// every node has been returned.
func (c *anonymousCursor) Next() *anonymousNode {
	if c.pool == nil || len(c.pool.nodes) == 0 {
		return nil
	}
	n := len(c.pool.nodes)
	if c.used == nil {
		c.used = make([]bool, n)
	}
	now := time.Now().UnixNano()
	isBlocked := func(node *anonymousNode) bool {
		return node.proxy != nil && node.proxy.blockedUntil.Load() > now
	}
	for c.offset < n {
		idx := (c.start + c.offset) % n
		c.offset++
		node := c.pool.nodes[idx]
		if isBlocked(node) {
			// The free tier flagged this egress IP: the answer would be the
			// same on every lane, so neither a fresh leg nor the cooldown
			// fallback below may return it.
			c.used[idx] = true
			continue
		}
		if node.proxy.pool || (!c.used[idx] && node.proxy.healthy.Load() && node.cooldownUntil.Load() <= now) {
			c.used[idx] = true
			return node
		}
	}
	if c.pool.hasPool {
		for range n {
			idx := (c.start + c.offset) % n
			c.offset++
			node := c.pool.nodes[idx]
			if node.proxy.pool && !isBlocked(node) {
				return node
			}
		}
	}
	choice := -1
	var earliest int64
	choiceHealthy := false
	for step := range n {
		idx := (c.start + step) % n
		if c.used[idx] {
			continue
		}
		node := c.pool.nodes[idx]
		if isBlocked(node) {
			continue
		}
		healthy := node.proxy.healthy.Load()
		until := node.cooldownUntil.Load()
		if choice < 0 || (healthy && !choiceHealthy) || (healthy == choiceHealthy && until < earliest) {
			choice, earliest, choiceHealthy = idx, until, healthy
		}
	}
	if choice >= 0 {
		c.used[choice] = true
		return c.pool.nodes[choice]
	}
	return nil
}

func (p *anonymousNodes) MarkSuccess(node *anonymousNode) {
	if node == nil {
		return
	}
	node.failures.Store(0)
	node.cooldownUntil.Store(0)
}

// RestoreProxy clears cooldowns for anonymous nodes bound to a recovered
// proxy, mirroring upstreamNodes.RestoreProxy for key nodes. Without this, an
// outage-era cooldown survives the proxy's recovery and the anonymous lane
// stays skipped even though the route is healthy again. It returns how many
// nodes it cleared.
func (p *anonymousNodes) RestoreProxy(proxy *proxyTransport) int {
	if p == nil || proxy == nil {
		return 0
	}
	cleared := 0
	for _, node := range p.nodes {
		if node.proxy != proxy {
			continue
		}
		if node.cooldownUntil.Load() == 0 && node.failures.Load() == 0 {
			continue
		}
		node.failures.Store(0)
		node.cooldownUntil.Store(0)
		cleared++
	}
	return cleared
}

// maxAnonymousRetryAfterMultiplier bounds an upstream Retry-After on the
// anonymous lane to the same 8x ceiling as its exponential backoff. The lane
// is rate limited per exit IP, and a cooling node is reached only through the
// cursor's fallback: after every eligible node, and not at all while #pool
// transports are present, since the cursor then keeps cycling those. Key
// lanes keep honoring Retry-After in full.
const maxAnonymousRetryAfterMultiplier = 8

// maxAnonymousQuotaCooldown bounds a 429 free-usage wall on the anonymous
// lane. Unlike the ordinary transport cap above, a 429 names the free tier's
// daily quota window, which upstream resets at 00:00 UTC and can be hours
// away (production observed retry-after ~20835s ≈ time to UTC midnight).
// Honoring it keeps a walled exit out of the cursor instead of re-walking it
// every couple of minutes, which only burns the remaining exit budget and adds
// 429 noise. Bounded so a pathological header cannot park an exit for days;
// the operator Reset-identity action clears it immediately.
const maxAnonymousQuotaCooldown = 26 * time.Hour

// MarkFailure cools node down after an error or a 401, 403, 429 or 5xx
// response; any other response leaves it untouched, and #pool nodes are never
// cooled. The cooldown doubles with each consecutive failure, from the base
// cooldown up to 8x. A non-429 Retry-After extends it up to that same 8x
// ceiling; a 429 free-usage wall is a daily quota window (resets at 00:00 UTC)
// and is honored in full up to maxAnonymousQuotaCooldown, so a spent exit is
// not re-walked every couple of minutes.
func (p *anonymousNodes) MarkFailure(node *anonymousNode, resp *http.Response, err error) {
	if node == nil || (node.proxy != nil && node.proxy.pool) {
		return
	}
	if err == nil && resp != nil && resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
		return
	}
	failures := node.failures.Add(1)
	delay := p.cooldown * time.Duration(1<<min(failures-1, 3))
	if resp != nil {
		if retryAfter := parseRetryAfter(resp.Header.Get("Retry-After")); retryAfter > delay {
			if resp.StatusCode == http.StatusTooManyRequests {
				delay = min(retryAfter, maxAnonymousQuotaCooldown)
			} else {
				delay = min(retryAfter, p.cooldown*maxAnonymousRetryAfterMultiplier)
			}
		}
	}
	node.cooldownUntil.Store(time.Now().Add(delay).UnixNano())
}

// ClearCooldowns resets every exit's failure and cooldown state so the
// anonymous lane re-admits traffic immediately. Used by the operator
// Reset-identity action after the daily free-tier window resets (00:00 UTC):
// our own cooldowns must not outlive the upstream wall. It also closes the lane
// breaker and forgets the strike history — a tripped breaker keeps
// anonymousLaneAvailable() false, which would let the quota pre-check block
// every request even after the reset. That breaker is our own timer, not an
// upstream verdict, so clearing each exit's cooldown plus the breaker is safe
// (per-exit proxy.blockedUntil, a real upstream IP-block verdict, is kept).
// Returns how many exits it cleared.
func (p *anonymousNodes) ClearCooldowns() int {
	if p == nil {
		return 0
	}
	cleared := 0
	for _, node := range p.nodes {
		if node.cooldownUntil.Load() == 0 && node.failures.Load() == 0 {
			continue
		}
		node.failures.Store(0)
		node.cooldownUntil.Store(0)
		cleared++
	}
	p.breakerUntil.Store(0)
	p.breakerStrikes.Store(0)
	p.consecutive.Store(0)
	p.probing.Store(false)
	return cleared
}

func (p *proxyTransports) hasHealthy() bool {
	for _, proxy := range p.items {
		if proxy.healthy.Load() {
			return true
		}
	}
	return false
}

func (p *proxyTransports) healthCounts() (total, healthy int) {
	if p == nil {
		return 0, 0
	}
	for _, proxy := range p.items {
		if proxy.healthy.Load() {
			healthy++
		}
	}
	return len(p.items), healthy
}

// transportPool builds the HTTP clients of every configured proxy entry, each
// entry starting healthy: a regular client and a Bun-disguised one
// (httpx.BunTransport) sharing the proxy, connect timeout, idle settings and
// responseHeaderTimeout as their header wait. A #pool entry gets HTTP/1.1
// transports without keep-alives, so every attempt opens a new connection
// through the pool; "direct" dials the upstream without any proxy, ignoring
// the proxy environment variables.
func transportPool(proxies []string, cfg config.PerformanceConfig, responseHeaderTimeout time.Duration) (*proxyTransports, error) {
	p := &proxyTransports{items: make([]*proxyTransport, 0, len(proxies))}
	for _, raw := range proxies {
		clean, isPool := config.ParseProxyEntry(raw)
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConns = cfg.MaxIdleConns
		transport.MaxIdleConnsPerHost = cfg.MaxIdleConnsPerHost
		transport.MaxConnsPerHost = cfg.MaxConnsPerHost
		transport.IdleConnTimeout = time.Duration(cfg.IdleConnTimeoutSeconds) * time.Second
		transport.ResponseHeaderTimeout = responseHeaderTimeout
		transport.ForceAttemptHTTP2 = !isPool
		transport.DisableKeepAlives = isPool
		if isPool {
			// Cloning DefaultTransport after its first dial inherits the
			// already-configured HTTP/2 ALPN and TLSNextProto map, which ignores
			// DisableKeepAlives and req.Close and multiplexes every request over
			// one CONNECT tunnel. An explicit empty TLSNextProto map and HTTP/1.1
			// ALPN force a brand-new TCP + CONNECT tunnel per attempt.
			transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
			if transport.TLSClientConfig == nil {
				transport.TLSClientConfig = &tls.Config{NextProtos: []string{"http/1.1"}}
			} else {
				tlsCfg := transport.TLSClientConfig.Clone()
				tlsCfg.NextProtos = []string{"http/1.1"}
				transport.TLSClientConfig = tlsCfg
			}
		}
		transport.DialContext = (&net.Dialer{
			Timeout:   time.Duration(cfg.ConnectTimeoutSeconds) * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext
		var proxyURL *url.URL
		if clean == "direct" {
			transport.Proxy = nil
		} else {
			u, err := url.Parse(clean)
			if err != nil {
				return nil, fmt.Errorf("parse proxy %s: %w", config.RedactURL(raw), err)
			}
			transport.Proxy = http.ProxyURL(u)
			proxyURL = u
		}
		bun, err := httpx.NewBunTransport(httpx.BunOptions{
			Proxy:                 proxyURL,
			ConnectTimeout:        time.Duration(cfg.ConnectTimeoutSeconds) * time.Second,
			ResponseHeaderTimeout: responseHeaderTimeout,
			IdleConnTimeout:       transport.IdleConnTimeout,
			MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
			DisableKeepAlives:     isPool,
		})
		if err != nil {
			return nil, fmt.Errorf("proxy %s: %w", config.RedactURL(raw), err)
		}
		proxy := &proxyTransport{index: len(p.items), name: raw, pool: isPool, client: &http.Client{Transport: transport}, bun: &http.Client{Transport: bun}}
		proxy.healthy.Store(true)
		p.items = append(p.items, proxy)
	}
	return p, nil
}

// proxyHealthResult is the outcome of one health check. failed is set only
// for a proxy-route failure (see isProxyFailure), and wasHealthy is the
// healthy flag as it stood before the check updated it.
type proxyHealthResult struct {
	proxy      *proxyTransport
	err        error
	failed     bool
	wasHealthy bool
}

// CheckHealth concurrently rechecks only proxies already marked unhealthy and
// waits for every check to finish. Healthy proxies, #pool transports and
// proxies whose check is already in flight are skipped. Any HTTP response
// from the test URL proves that the route is reachable and restores the
// proxy; any error keeps it unhealthy.
func (p *proxyTransports) CheckHealth(ctx context.Context, target string, timeout time.Duration) []proxyHealthResult {
	results := make(chan proxyHealthResult, len(p.items))
	checks := 0
	for _, proxy := range p.items {
		if proxy.pool || proxy.healthy.Load() || !proxy.checking.CompareAndSwap(false, true) {
			continue
		}
		// A real request may have restored the proxy between the first health
		// read and claiming this check.
		if proxy.healthy.Load() {
			proxy.checking.Store(false)
			continue
		}
		checks++
		go func() {
			results <- p.checkClaimedProxy(ctx, proxy, target, timeout)
		}()
	}
	out := make([]proxyHealthResult, 0, checks)
	for range checks {
		out = append(out, <-results)
	}
	return out
}

// checkClaimedProxy sends one GET to target through proxy after the caller
// has acquired checking, and releases that claim when done. Any HTTP response
// marks the proxy healthy, a proxy-route failure marks it unhealthy, and any
// other error leaves the flag as it is.
func (p *proxyTransports) checkClaimedProxy(ctx context.Context, proxy *proxyTransport, target string, timeout time.Duration) proxyHealthResult {
	defer proxy.checking.Store(false)
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, target, nil)
	if err == nil {
		req.Header.Set("User-Agent", httpx.V2UserAgent())
		resp, requestErr := proxy.client.Do(req)
		err = requestErr
		if resp != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
		}
	}
	result := proxyHealthResult{proxy: proxy, err: err, wasHealthy: proxy.healthy.Load()}
	if err == nil {
		result.wasHealthy = proxy.healthy.Swap(true)
	} else if !errors.Is(err, context.Canceled) {
		// A probe is a plain HTTP GET issued *through* the proxy. If it did not
		// return a response, this proxy cannot currently serve traffic — the
		// CONNECT was refused, the tunnel broke, the connection was reset, or it
		// timed out. Every such outcome must count as a failure.
		//
		// isProxyFailure() only recognized timeouts and ECONNREFUSED, so a proxy
		// whose CONNECT is rejected for any other reason (a provider refusing
		// with its own error, e.g. an exhausted-bandwidth response) was reported
		// as "inconclusive". It then stayed healthy forever: never taken out of
		// rotation, never re-bound for key traffic. Only cancellation is exempt,
		// because that says the *caller* gave up, not that the proxy is down.
		result.failed = true
		result.wasHealthy = proxy.healthy.Swap(false)
	}
	return result
}

// isProxyFailure deliberately recognizes only failures that say the proxy
// route is unavailable: a timeout or a connection refusal. HTTP responses,
// timeouts in the first-event wait (the upstream already answered with
// headers) and unrelated transport/protocol errors must not evict a proxy.
func isProxyFailure(err error) bool {
	if errors.Is(err, errFirstEventTimeout) || upstreamAccepted(err) {
		return false // The upstream accepted HTTP; slow generation is not a broken proxy.
	}
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// upstreamNode keeps a key stable while allowing its proxy binding to change
// atomically when a proxy becomes unavailable.
type upstreamNode struct {
	key            string
	index          int
	preferredProxy int
	proxyIndex     atomic.Int64
	failures       atomic.Uint32
	cooldownUntil  atomic.Int64
	// quotaUntil records when this key's quota window is believed to reopen
	// after a 429 free-usage-limit style rejection (v1.5.0). It is a semantic
	// superset of cooldownUntil: every quota-cooled key is also cooldown-
	// cooled, but the probe loop and the quota pre-check read quotaUntil to
	// tell "wait for the window" apart from an ordinary transport cooldown.
	// probeNextAt is the earliest time the quota probe loop may test this key
	// again with one minimal real request.
	quotaUntil  atomic.Int64
	probeNextAt atomic.Int64
	// credUntil (v1.7.0) records when this key's credential quarantine ends
	// after a 401/403: the upstream rejected the key itself, not the request
	// or the quota window, so the key leaves rotation for a long, configured
	// stretch instead of the short failure cooldown. Like quotaUntil it is a
	// superset of cooldownUntil (MarkFailure keeps them equal), but it reads
	// through the probe loop and the credential pre-check as a distinct
	// failure class: a quarantined key must not masquerade as quota-walled.
	credUntil atomic.Int64
	// rebindFiredAt (v1.6.0) is the last wall-triggered TetherPool battery
	// report for this key, spacing reports rebind_min_interval_seconds apart.
	rebindFiredAt atomic.Int64
	// credStreak (v1.8.0) counts consecutive real-traffic credential
	// rejections (401/403) seen by MarkFailure. Quota-probe rejections go
	// through RepinCredentialQuarantine and never touch this counter, and a
	// listing success (MarkListingSuccess) deliberately does not reset it —
	// a listing only proves the endpoint answers, not that inference
	// authenticates. Only a real inference success clears the streak.
	credStreak atomic.Uint32
	// evictAt (v1.8.0) is when the evictor may remove this credential-dead
	// key from the config. Zero means no eviction is pending. It is armed by
	// MarkFailure once credStreak reaches the pool's credentialDeathStreak,
	// observation window = credentialQuarantine, and disarmed by any real
	// inference or probe success before the deadline.
	evictAt atomic.Int64
	// uaVersion (v1.7.4) is the v2 client release this key claims in its
	// User-Agent, drawn from the fingerprint pool by the key's fingerprint.
	// Empty means the global claimed version: the anonymous lane and callers
	// without a key-bound fingerprint share one identity by design.
	uaVersion string
}

// upstreamNodes is one tier's key pool. bindingsMu serializes rebinding and
// guards bindingCount, the number of keys bound to each proxy index; a node's
// proxyIndex is atomic, so reading a binding needs no lock.
type upstreamNodes struct {
	nodes        []*upstreamNode
	transports   *proxyTransports
	next         atomic.Uint64
	cooldown     time.Duration
	bindingsMu   sync.Mutex
	bindingCount []int
	// quotaProbeInterval paces how often the quota probe loop may test one
	// quota-cooled key (v1.5.0). Zero disables quota marking and probing for
	// the pool, keeping the pre-v1.5 behavior.
	quotaProbeInterval time.Duration
	// credentialQuarantine (v1.7.0) is how long a key stays out of rotation
	// after a 401/403. Zero keeps the pre-v1.7 behavior: the ordinary failure
	// cooldown only, with the key back in rotation when it expires.
	credentialQuarantine time.Duration
	// credentialDeathStreak (v1.8.0) is how many consecutive real-traffic
	// credential rejections arm an automatic eviction of the key from the
	// config once the credential quarantine (the observation window) lapses.
	// Zero disables the feature. The RuntimeController reads the same value
	// back to decide whether the evictor goroutine runs.
	credentialDeathStreak int
	// onEvictionScheduled / onEvictionCanceled (v1.8.0) surface the arm and
	// disarm of an automatic eviction to the gateway logger; the pool itself
	// stays log-free. Both are optional and installed by gateway.New.
	onEvictionScheduled func(keyID string, streak uint32, evictAt time.Time)
	onEvictionCanceled  func(keyID string)
}

// nodePool distributes keys over proxies in round-robin order. When there
// are fewer keys than proxies, the remaining proxies are intentionally idle and
// can take over a key immediately if an active proxy fails. It needs at least
// one proxy transport.
func nodePool(keys []string, transports *proxyTransports, cooldown time.Duration) (*upstreamNodes, error) {
	if transports == nil || len(transports.items) == 0 {
		return nil, fmt.Errorf("at least one proxy transport is required")
	}
	pool := &upstreamNodes{
		nodes:        make([]*upstreamNode, 0, len(keys)),
		transports:   transports,
		cooldown:     cooldown,
		bindingCount: make([]int, len(transports.items)),
	}
	if len(keys) == 0 {
		return pool, nil
	}
	for i, key := range keys {
		proxyIndex := i % len(transports.items)
		// Each key claims its own v2 release from the fingerprint pool so
		// keys on distinct exits also carry distinct client identities (v1.7.4).
		node := &upstreamNode{
			key:            key,
			index:          i,
			preferredProxy: proxyIndex,
			uaVersion:      httpx.V2VersionForKey(config.Fingerprint(key)),
		}
		node.proxyIndex.Store(int64(proxyIndex))
		pool.nodes = append(pool.nodes, node)
		pool.bindingCount[proxyIndex]++
	}
	return pool, nil
}

// RestoreProxy moves keys that were originally assigned to a recovered proxy
// back to it, clearing their failure counts and cooldowns, and returns how
// many keys moved. Proxies without an original key simply become healthy
// failover candidates again.
func (p *upstreamNodes) RestoreProxy(recoveredProxy int) int {
	if p == nil || p.transports == nil || recoveredProxy < 0 || recoveredProxy >= len(p.transports.items) {
		return 0
	}
	p.bindingsMu.Lock()
	defer p.bindingsMu.Unlock()

	moved := 0
	for _, node := range p.nodes {
		current := int(node.proxyIndex.Load())
		if node.preferredProxy != recoveredProxy || current == recoveredProxy {
			continue
		}
		if current >= 0 && current < len(p.bindingCount) {
			p.bindingCount[current]--
		}
		p.bindingCount[recoveredProxy]++
		node.proxyIndex.Store(int64(recoveredProxy))
		node.failures.Store(0)
		node.cooldownUntil.Store(0)
		moved++
	}
	return moved
}

func (p *upstreamNodes) Len() int { return len(p.nodes) }

// NodeByID resolves a node by its stable fingerprint. Callers only ever hold
// the fingerprint, never the key value, so the lookup cannot leak a secret.
func (p *upstreamNodes) NodeByID(id string) *upstreamNode {
	if p == nil || id == "" {
		return nil
	}
	for _, node := range p.nodes {
		if config.Fingerprint(node.key) == id {
			return node
		}
	}
	return nil
}

func (p *upstreamNodes) Proxy(node *upstreamNode) *proxyTransport {
	if p == nil || node == nil || p.transports == nil {
		return nil
	}
	index := int(node.proxyIndex.Load())
	if index < 0 || index >= len(p.transports.items) {
		return nil
	}
	return p.transports.items[index]
}

// RebindProxy moves every key currently using failedProxy to the least-loaded
// healthy proxy. Empty proxies are selected in configuration order; otherwise
// one of the least-loaded proxies is chosen at random. If every alternative is
// currently unhealthy, it still moves the key to the least-loaded alternative.
// Moved keys start with a clean failure count and cooldown. It returns how
// many keys moved; with a single proxy there is nowhere to move them.
func (p *upstreamNodes) RebindProxy(failedProxy int) int {
	if p == nil || p.transports == nil || len(p.transports.items) < 2 || failedProxy < 0 || failedProxy >= len(p.transports.items) {
		return 0
	}
	p.bindingsMu.Lock()
	defer p.bindingsMu.Unlock()

	moved := 0
	for _, node := range p.nodes {
		if int(node.proxyIndex.Load()) != failedProxy {
			continue
		}
		target := p.replacementLocked(failedProxy, true)
		if target < 0 {
			target = p.replacementLocked(failedProxy, false)
		}
		if target < 0 {
			continue
		}
		p.bindingCount[failedProxy]--
		p.bindingCount[target]++
		node.proxyIndex.Store(int64(target))
		node.failures.Store(0)
		node.cooldownUntil.Store(0)
		moved++
	}
	return moved
}

// replacementLocked picks the proxy a key leaving failedProxy moves to: the
// first proxy in configuration order with no keys bound, otherwise a random
// one of the least-loaded, considering only healthy proxies when healthyOnly
// is set. It returns -1 when no proxy qualifies. The caller must hold
// bindingsMu.
func (p *upstreamNodes) replacementLocked(failedProxy int, healthyOnly bool) int {
	minimum := int(^uint(0) >> 1)
	candidates := make([]int, 0, len(p.transports.items)-1)
	for i := range p.transports.items {
		if i == failedProxy || healthyOnly && !p.transports.items[i].healthy.Load() {
			continue
		}
		count := p.bindingCount[i]
		if count == 0 {
			return i
		}
		if count < minimum {
			minimum = count
			candidates = candidates[:0]
			candidates = append(candidates, i)
		} else if count == minimum {
			candidates = append(candidates, i)
		}
	}
	if len(candidates) == 0 {
		return -1
	}
	return candidates[rand.IntN(len(candidates))]
}

type nodeCursor struct {
	pool *upstreamNodes
	next int
}

// Cursor reserves a different starting node for each concurrent request.
// Selection is delayed until Next, so a node marked failed by the preceding
// attempt is immediately skipped. Both Cursor and Next allocate no memory.
func (p *upstreamNodes) Cursor() nodeCursor {
	if len(p.nodes) == 0 {
		return nodeCursor{pool: p}
	}
	return nodeCursor{pool: p, next: int((p.next.Add(1) - 1) % uint64(len(p.nodes)))}
}

// CursorFor returns a cursor whose first choice is stable for the supplied
// affinity key. This keeps every turn in a conversation on the same upstream
// key while retaining Next's cooldown-aware failover behavior. Empty affinity
// keys keep the round-robin behavior used by background tasks.
func (p *upstreamNodes) CursorFor(affinity string) nodeCursor {
	if affinity == "" || len(p.nodes) == 0 {
		return p.Cursor()
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(affinity))
	return nodeCursor{pool: p, next: int(hash.Sum64() % uint64(len(p.nodes)))}
}

// Next chooses an uncooled key on a healthy proxy first, then the earliest
// cooling key on any healthy proxy. A quota-walled key (quotaUntil in the
// future, v1.8.7) counts as cooling no matter what its short cooldownUntil
// says — the upstream Retry-After of a wall runs hours, and handing traffic
// back to a walled key before its window reopens only burns 429 legs (222 of
// yesterday's 200s first burned one). Only when no healthy proxy has a key
// does it fall back to an uncooled key on an unhealthy proxy, then the
// earliest cooldown overall — so a fully walled pool still returns the
// earliest-reopening key and the pre-check/fast-fail semantics stay intact.
// It moves the cursor past the selected node. Unlike anonymousCursor.Next it
// never returns nil for a non-empty pool and may revisit a node, so callers
// bound attempts themselves.
func (c *nodeCursor) Next() *upstreamNode {
	if c.pool == nil || len(c.pool.nodes) == 0 {
		return nil
	}
	now := time.Now().UnixNano()
	ready, healthyReady := -1, -1
	var earliest, healthyEarliest int64
	choice, healthyChoice := -1, -1
	for offset := range len(c.pool.nodes) {
		i := (c.next + offset) % len(c.pool.nodes)
		node := c.pool.nodes[i]
		proxy := c.pool.Proxy(node)
		healthy := proxy != nil && proxy.healthy.Load()
		until := node.cooldownUntil.Load()
		if walled := node.quotaUntil.Load(); walled > until {
			until = walled
		}
		if until <= now {
			if healthy {
				healthyReady = i
				break
			}
			if ready < 0 {
				ready = i
			}
			continue
		}
		if healthy && (healthyChoice < 0 || until < healthyEarliest) {
			healthyChoice, healthyEarliest = i, until
		}
		if choice < 0 || until < earliest {
			choice, earliest = i, until
		}
	}
	if healthyReady >= 0 {
		choice = healthyReady
	} else if healthyChoice >= 0 {
		choice = healthyChoice
	} else if ready >= 0 {
		choice = ready
	} else if choice < 0 {
		return nil
	}
	c.next = (choice + 1) % len(c.pool.nodes)
	return c.pool.nodes[choice]
}

func (p *upstreamNodes) MarkSuccess(node *upstreamNode) {
	node.failures.Store(0)
	node.cooldownUntil.Store(0)
	node.quotaUntil.Store(0)
	node.credUntil.Store(0)
	node.probeNextAt.Store(0)
	// v1.8.0: a real inference success proves the credential alive — cancel a
	// pending eviction and reset the credential streak entirely.
	node.credStreak.Store(0)
	if node.evictAt.Swap(0) != 0 && p.onEvictionCanceled != nil {
		p.onEvictionCanceled(config.KeyDisplayID(node.key))
	}
}

// MarkListingSuccess records that a model-catalog listing succeeded through
// this key. That proves the key and its proxy transport work, not that the
// quota window reopened — listings answer 200 even while inference is
// quota-walled — so the quota state (v1.5.0) is deliberately left alone and
// only a real inference success or a quota probe clears it. A listing does
// prove the credential itself works (the upstream authenticated the key), so
// the credential quarantine (v1.7.0) is cleared here.
func (p *upstreamNodes) MarkListingSuccess(node *upstreamNode) {
	node.failures.Store(0)
	node.cooldownUntil.Store(0)
	node.credUntil.Store(0)
	// v1.8.0 note: the credential streak and any pending eviction are
	// deliberately left alone here. A listing succeeds even while inference
	// rejects the credential (observed live on vJ7MJ), so a listing proves
	// neither that inference authenticates nor that the streak is broken;
	// only MarkSuccess may clear them.
}

// ClearCooldowns resets every key's failure, quota and quota-probe state so the
// pool re-admits traffic immediately. Used by the operator Reset-identity
// action after the daily free-tier window resets (00:00 UTC): our own
// bookkeeping must not outlive the upstream wall. A key still inside a
// credential quarantine (credUntil in the future) is left untouched — a dead
// key's 401/403 is not a quota window, and clearing it would only re-hammer
// the upstream with a rejected credential. For the keys it does clear it also
// zeroes the credential streak and any pending eviction, so a key that happened
// to be one rejection short of death is not evicted moments after an operator
// reset (a genuinely dead key re-accumulates the streak from live traffic).
// Returns how many keys it cleared.
func (p *upstreamNodes) ClearCooldowns() int {
	if p == nil {
		return 0
	}
	now := time.Now().UnixNano()
	cleared := 0
	for _, node := range p.nodes {
		if node.credUntil.Load() > now {
			continue
		}
		if node.cooldownUntil.Load() == 0 && node.quotaUntil.Load() == 0 && node.failures.Load() == 0 &&
			node.credStreak.Load() == 0 && node.evictAt.Load() == 0 {
			continue
		}
		node.failures.Store(0)
		node.cooldownUntil.Store(0)
		node.quotaUntil.Store(0)
		node.probeNextAt.Store(0)
		node.rebindFiredAt.Store(0)
		node.credStreak.Store(0)
		node.evictAt.Store(0)
		cleared++
	}
	return cleared
}

// MarkFailure cools node down after an error or a 401, 403, 429 or 5xx
// response; any other response leaves it untouched. The cooldown doubles with
// each consecutive failure, from the base cooldown up to 8x, and an upstream
// Retry-After longer than that is honored in full. A 429 additionally marks
// the key quota-cooled until the same instant, so the probe loop and the
// quota pre-check can tell a spent quota window from an ordinary cooldown.
// A 401/403 (v1.7.0) quarantines the key until the same instant as a longer,
// configured credential quarantine: the upstream rejected the key itself, so
// retrying it every cooldown expiry only burns requests and hands 401s to
// callers. The probe loop re-tests quarantined keys like quota-cooled ones.
func (p *upstreamNodes) MarkFailure(node *upstreamNode, resp *http.Response, err error) {
	if err == nil && resp != nil && resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
		return
	}
	until := time.Now().Add(p.cooldownFor(node, resp, err))
	node.cooldownUntil.Store(until.UnixNano())
	switch {
	case resp != nil && resp.StatusCode == http.StatusTooManyRequests:
		node.quotaUntil.Store(until.UnixNano())
		if p.quotaProbeInterval > 0 {
			// One quick probe after the wall hits detects an early lift; if it
			// is still walled, probeQuotaKey backs off toward the window's
			// reopen time instead of hammering the wall every interval.
			node.probeNextAt.Store(time.Now().Add(p.quotaProbeInterval).UnixNano())
		}
	case resp != nil && p.credentialQuarantine > 0 && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden):
		// A credential rejection ignores the short exponential cooldown and
		// the upstream Retry-After (meaningless for a dead key): quarantine
		// for the configured stretch, resetting the cooldown to the same
		// instant so the selection logic skips the key for as long.
		credUntil := time.Now().Add(p.credentialQuarantine)
		node.credUntil.Store(credUntil.UnixNano())
		node.cooldownUntil.Store(credUntil.UnixNano())
		node.failures.Store(0) // the quarantine is not a streak; start clean on return
		if p.quotaProbeInterval > 0 {
			node.probeNextAt.Store(time.Now().Add(p.quotaProbeInterval).UnixNano())
		}
		// v1.8.0: count the streak and arm the eviction once it reaches the
		// configured death streak. The observation window is the same
		// quarantine stretch: if the key recovers (probe or real traffic
		// succeeds) before evictAt lapses, MarkSuccess disarms the eviction.
		p.noteCredentialDeath(node, credUntil)
	}
}

// cooldownFor returns the cooldown MarkFailure would apply: the base cooldown
// doubled per consecutive failure up to 8x, overridden by a longer upstream
// Retry-After.
func (p *upstreamNodes) cooldownFor(node *upstreamNode, resp *http.Response, err error) time.Duration {
	failures := node.failures.Add(1)
	multiplier := time.Duration(1 << min(failures-1, 3))
	delay := p.cooldown * multiplier
	if resp != nil {
		if retryAfter := parseRetryAfter(resp.Header.Get("Retry-After")); retryAfter > delay {
			delay = retryAfter
		}
	}
	return delay
}

// maxQuotaProbeGap bounds how long the quota probe waits between tests of a
// walled key. The 429 free-usage wall lasts until the daily window resets
// (hours away), so probing every quota_probe_interval (default 10m) hammers the
// wall dozens of times per key per window. We probe no sooner than the
// configured interval, no later than the wall's own reopen time, and at most
// this far apart so an early lift is still caught.
const maxQuotaProbeGap = 2 * time.Hour

// nextQuotaProbeAt returns when the quota probe should next test a key that
// just hit a 429. It never fires before now+interval (respect the configured
// probe cadence), never after the wall's reopen time, and never leaves a gap
// longer than maxQuotaProbeGap.
func nextQuotaProbeAt(now, quotaUntil time.Time, interval time.Duration) time.Time {
	next := now.Add(interval)
	if quotaUntil.After(next) {
		// The wall is farther out than the configured cadence: stretch the gap
		// toward the reopen time, but never past the probe ceiling.
		capped := now.Add(maxQuotaProbeGap)
		if quotaUntil.Before(capped) {
			next = quotaUntil
		} else {
			next = capped
		}
	}
	return next
}

// QuotaCooledNodes returns the pool's keys that are currently quota-cooled.
func (p *upstreamNodes) QuotaCooledNodes() []*upstreamNode {
	if p == nil {
		return nil
	}
	now := time.Now().UnixNano()
	var cooled []*upstreamNode
	for _, node := range p.nodes {
		if node.quotaUntil.Load() > now {
			cooled = append(cooled, node)
		}
	}
	return cooled
}

// CredentialQuarantinedNodes returns the pool's keys that are currently
// credential-quarantined (v1.7.0) — the upstream 401/403'd the key itself.
func (p *upstreamNodes) CredentialQuarantinedNodes() []*upstreamNode {
	if p == nil {
		return nil
	}
	now := time.Now().UnixNano()
	var quarantined []*upstreamNode
	for _, node := range p.nodes {
		if node.credUntil.Load() > now {
			quarantined = append(quarantined, node)
		}
	}
	return quarantined
}

// AllCredentialQuarantined mirrors AllUnavailable for the credential class
// (v1.7.0): whether every key of this pool is currently quarantined after a
// 401/403 and when the first one reopens. The credential pre-check uses this
// to reject a request with zero upstream calls instead of burning attempts
// on keys the upstream has already rejected.
func (p *upstreamNodes) AllCredentialQuarantined() (time.Time, bool) {
	if p == nil || len(p.nodes) == 0 {
		return time.Time{}, false
	}
	now := time.Now().UnixNano()
	earliest := time.Time{}
	for _, node := range p.nodes {
		until := node.credUntil.Load()
		if until <= now {
			return time.Time{}, false
		}
		if earliest.IsZero() || until < earliest.UnixNano() {
			earliest = time.Unix(0, until)
		}
	}
	return earliest, true
}

// ProbeDueNodes returns the pool's keys whose probe is due: keys marked
// unavailable in a way the probe loop can re-test — quota-cooled (429) or
// credential-quarantined (401/403, v1.7.0) — and whose probeNextAt has
// elapsed. A key in the ordinary failure cooldown is not probed: that
// cooldown exists to absorb transport blips, and time alone resolves them.
func (p *upstreamNodes) ProbeDueNodes() []*upstreamNode {
	if p == nil {
		return nil
	}
	now := time.Now().UnixNano()
	var due []*upstreamNode
	for _, node := range p.nodes {
		if node.probeNextAt.Load() == 0 {
			continue
		}
		if node.quotaUntil.Load() <= now && node.credUntil.Load() <= now {
			// Marked for probing but no longer walled or quarantined (the
			// cooldown expired, or a listing success cleared the state):
			// drop the stale probe mark so the zero value stays canonical.
			node.probeNextAt.Store(0)
			continue
		}
		if node.probeNextAt.Load() <= now {
			due = append(due, node)
		}
	}
	return due
}

// RepinCredentialQuarantine rolls a credential quarantine forward (v1.7.1)
// when it is about to expire while the probe loop still sees the key rejected.
// MarkFailure fixes the horizon to one full quarantine stretch; without this,
// a key the upstream keeps rejecting expires out of the wall between two
// probes, re-enters rotation, and the next live request re-takes the 401 that
// synthesizes a 503 — the saw-tooth the quarantine exists to prevent. Because
// probes run at most one interval apart while a key is walled, expiry always
// has a probe within the final interval, and this renewal keeps the key out
// until a probe (or a real request) sees the upstream accept it again.
func (p *upstreamNodes) RepinCredentialQuarantine(node *upstreamNode) {
	if p == nil || p.credentialQuarantine <= 0 || p.quotaProbeInterval <= 0 {
		return
	}
	credUntil := node.credUntil.Load()
	now := time.Now().UnixNano()
	if credUntil <= now {
		return
	}
	if time.Duration(credUntil-now) > p.quotaProbeInterval {
		// Expiry is beyond the next probe; that probe's verdict decides.
		return
	}
	until := time.Now().Add(p.credentialQuarantine).UnixNano()
	if until > credUntil {
		node.credUntil.Store(until)
		// Keep the superset invariant MarkFailure maintains: cooldownUntil
		// covers credUntil so key selection skips it for the same stretch.
		if node.cooldownUntil.Load() < until {
			node.cooldownUntil.Store(until)
		}
	}
}

// noteCredentialDeath advances a key's credential-death streak by one and
// arms the eviction once the streak reaches the configured death count
// (v1.8.0). v1.8.3 widened the callers from real-traffic 401/403 alone to the
// quota probe's 401/403 as well: the probe is an inference-shaped request
// through the key, and since v1.8.2 the whole-pool pre-check blocks live
// traffic whenever every usable key is walled — a walled pool then never
// reaches a dead key with real traffic, and the probe is the only observer
// left (the original probe exclusion assumed real traffic keeps flowing).
// The observation window is the credential quarantine in effect at the call;
// a probe 401 on a not-yet-quarantined key advances the streak but cannot
// arm — real traffic quarantines the key on its next 401 and arms from that
// fresh window. Any success (MarkSuccess) resets the streak and cancels.
func (p *upstreamNodes) noteCredentialDeath(node *upstreamNode, credUntil time.Time) {
	if p == nil || node == nil {
		return
	}
	streak := node.credStreak.Add(1)
	if p.credentialDeathStreak > 0 && streak >= uint32(p.credentialDeathStreak) &&
		node.evictAt.Load() == 0 && credUntil.After(time.Now()) {
		node.evictAt.Store(credUntil.UnixNano())
		if p.onEvictionScheduled != nil {
			p.onEvictionScheduled(config.KeyDisplayID(node.key), streak, credUntil)
		}
	}
}

// MarkProbation (v1.8.1) puts a freshly probe-recovered key on a short soft
// cooldown: the selection cursor (Next reads cooldownUntil only) demotes it
// to the earliest-cooling fallback bucket, so hot traffic reaches keys that
// were never walled first, and the recovered key stops absorbing the burst
// that re-walled it within seconds (151 probe recoveries → immediate re-429
// in production). Deliberately does NOT touch quotaUntil — that field feeds
// AllUnavailable and the pre-checks, and a probation that looked like a wall
// would keep whole-pool rejections firing. Nothing clears a probation early:
// it lapses passively, and the quota probe loop has no business with it.
func (p *upstreamNodes) MarkProbation(node *upstreamNode, d time.Duration) {
	if p == nil || node == nil || d <= 0 {
		return
	}
	if until := time.Now().Add(d).UnixNano(); until > node.cooldownUntil.Load() {
		node.cooldownUntil.Store(until)
	}
}

// EvictionDueNodes returns the keys whose eviction deadline (v1.8.0) has
// lapsed while their credential streak is still at or beyond the death
// threshold — i.e. the key stayed credential-dead through the whole
// observation window and may now be removed from the config. A key whose
// streak was reset by a success before the deadline never appears here
// because MarkSuccess cleared evictAt alongside the streak.
func (p *upstreamNodes) EvictionDueNodes() []*upstreamNode {
	if p == nil || p.credentialDeathStreak <= 0 {
		return nil
	}
	due := make([]*upstreamNode, 0, 1)
	now := time.Now().UnixNano()
	for _, node := range p.nodes {
		if evictAt := node.evictAt.Load(); evictAt != 0 && evictAt <= now &&
			node.credStreak.Load() >= uint32(p.credentialDeathStreak) {
			due = append(due, node)
		}
	}
	return due
}

// EvictionPending counts the keys with an automatic eviction (v1.8.0) armed
// but not yet due. Health exposes the number so a scheduled eviction is
// visible before it executes.
func (p *upstreamNodes) EvictionPending() int {
	if p == nil || p.credentialDeathStreak <= 0 {
		return 0
	}
	pending := 0
	for _, node := range p.nodes {
		if node.evictAt.Load() != 0 {
			pending++
		}
	}
	return pending
}

// AllUnavailable reports whether every key of this pool is unavailable to
// inference traffic, when the first one reopens, and whether any key is
// quota-walled. A key is unavailable while quota-cooled (quotaUntil) or
// credential-quarantined (credUntil): v1.8.2 added the credential leg because
// a 401-dead key holds quotaUntil=0, which used to keep whole-pool judgments
// false on mixed pools — the entry pre-check and the mid-walk fast fail then
// never fired even when every usable key was walled (the 2026-11-18 tebi
// 499s). The quota flag separates wall classes for the caller: a pool whose
// keys are all credential-quarantined reports all=true with quota=false, so
// quotaWall stands down and credentialWall keeps the 503 classification —
// including the cross-pool shape (v1.8.3: zen all-quota + go all-credential
// used to kill the whole verdict and skip the pre-check).
func (p *upstreamNodes) AllUnavailable() (earliest time.Time, all, quotaWalled bool) {
	if p == nil || len(p.nodes) == 0 {
		return time.Time{}, false, false
	}
	now := time.Now().UnixNano()
	for _, node := range p.nodes {
		until := node.quotaUntil.Load()
		if until > now {
			quotaWalled = true
		}
		if cred := node.credUntil.Load(); cred > until {
			until = cred
		}
		if until <= now {
			return time.Time{}, false, false
		}
		if earliest.IsZero() || until < earliest.UnixNano() {
			earliest = time.Unix(0, until)
		}
	}
	return earliest, true, quotaWalled
}

// parseRetryAfter reads a Retry-After header in delta-seconds or HTTP-date
// form. It returns 0 for an empty, non-positive or unparsable value and for a
// date already in the past.
func parseRetryAfter(value string) time.Duration {
	if seconds, err := strconv.Atoi(strings.TrimSpace(value)); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		return max(time.Until(when), 0)
	}
	return 0
}
