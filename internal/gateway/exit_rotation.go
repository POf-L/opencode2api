package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/httpx"
)

// exitRotationTimeout bounds one control call. It is short because the call
// happens while a client waits for the retry the rotation authorizes.
const exitRotationTimeout = 10 * time.Second

// The 202 (Accepted) answer: the controller started a background egress
// refresh and told the gateway to come back. The gateway then polls the
// controller's /health until that refresh reports done, so the retry is sent
// through a fresh egress instead of the flagged one. exitRefreshWait bounds
// the total wait - a refresh normally takes seconds and the controller side
// times out at sixty - exitRefreshFirst is the delay before the first probe,
// and exitRefreshPoll is the cap the backoff between probes grows to.
const (
	exitRefreshWait  = 60 * time.Second
	exitRefreshFirst = 500 * time.Millisecond
	exitRefreshPoll  = 2 * time.Second
)

// exitRotator asks an external proxy-pool controller to move the egress behind
// a proxy transport to another exit, for the rejections a pool cannot fix
// itself: an HTTP 429 free-usage limit and the free tier's IP-abuse 403 are
// scoped to the egress address, not to the request, key, or session, so
// retrying through the same address only repeats the answer.
//
// The hit window mirrors the controller's own expectations (see
// config.ExitRotationConfig): one 429 can be a burst limit rather than an
// exhausted exit, and a false report cools a healthy exit for hours. Control
// calls are serialized rather than spaced: a request that watched an exit
// reject it must be able to rotate again immediately after the retry fails,
// and the requests that arrive during a rotation wait for it and share its
// result rather than being turned away.
type exitRotator struct {
	urls    []string
	minHits int
	window  time.Duration
	// debounce is kept from the configuration schema; rotations triggered by a
	// live attempt are never delayed by it (see the type comment).
	debounce  time.Duration
	onIPBlock bool
	client    *http.Client

	mu       sync.Mutex
	hits     []time.Time
	lastCall time.Time
	// inflight keeps one control call at a time and lets the requests that
	// arrive during it share its result. A request that just watched an exit
	// reject it must not wait on a keep-alive window to rotate, but it must
	// not be refused either: the fresh egress the running rotation installs is
	// exactly what it needs.
	inflightMu sync.Mutex
	inflight   chan struct{}
	settled    rotateResult
}

// rotateResult is the outcome of one control call and the endpoint that
// produced it, so a waiting request can reuse both - including the /rotate URL
// a background refresh must be polled on.
type rotateResult struct {
	outcome  rotateOutcome
	endpoint string
}

// newExitRotator builds the rotator for cfg, or nil when none is configured.
func newExitRotator(cfg *config.ExitRotationConfig) *exitRotator {
	if cfg == nil || cfg.URL == "" {
		return nil
	}
	onIPBlock := cfg.RotateOnIPBlock == nil || *cfg.RotateOnIPBlock
	urls := append([]string(nil), cfg.URLs...)
	if len(urls) == 0 && cfg.URL != "" {
		urls = []string{cfg.URL}
	}
	return &exitRotator{
		urls:      urls,
		minHits:   max(cfg.MinHits, 1),
		window:    time.Duration(cfg.WindowSeconds) * time.Second,
		debounce:  time.Duration(cfg.DebounceSeconds) * time.Second,
		onIPBlock: onIPBlock,
		client:    &http.Client{Timeout: exitRotationTimeout},
	}
}

// Count records one exit-scoped rejection and reports whether it is the hit
// that should trigger a rotation.
func (r *exitRotator) Count() bool {
	if r == nil {
		return false
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	cutoff := now.Add(-r.window)
	kept := r.hits[:0]
	for _, at := range r.hits {
		if at.After(cutoff) {
			kept = append(kept, at)
		}
	}
	r.hits = append(kept, now)
	if len(r.hits) < r.minHits {
		return false
	}
	r.lastCall = now
	r.hits = r.hits[:0]
	return true
}

// Permit claims one immediate rotation, for a rejection that is already
// definitive for the address. The in-flight guard in call still applies.
func (r *exitRotator) Permit() bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	r.lastCall = now
	r.hits = r.hits[:0]
	return true
}

// rotateOutcome classifies the controller's answer to one /rotate call.
type rotateOutcome int

const (
	// rotateRefused: a transport error, a 503 (nothing the controller could
	// do: the refresh budget is spent, another refresh is already in flight,
	// or both legs refused), or another rotation already running here. The
	// caller must back off instead of retrying through the same transport now.
	rotateRefused rotateOutcome = iota
	// rotateRefreshing: the controller accepted the request and started a
	// background egress refresh (202). The caller should wait for the
	// controller's /health to report the refresh done before retrying.
	rotateRefreshing
	// rotateReady: the controller switched the pool synchronously (200); a
	// healthy exit is behind the transport and the retry may go now.
	rotateReady
)

// call asks the controller for a fresh exit and reports the best outcome
// together with the endpoint that produced it. One control call runs at a
// time: a request that arrives while another rotation is running waits for it
// and reuses its outcome, because the egress that rotation installed is the
// one it would have asked for. Requests run on a detached context: when the
// client has already gone, rotating still shortens the next failure.
func (r *exitRotator) call(ctx context.Context) (rotateOutcome, string) {
	r.inflightMu.Lock()
	running := r.inflight
	if running == nil {
		running = make(chan struct{})
		r.inflight = running
		r.inflightMu.Unlock()
		result := r.perform(ctx)
		r.inflightMu.Lock()
		r.settled = result
		r.inflight = nil
		r.inflightMu.Unlock()
		close(running)
		return result.outcome, result.endpoint
	}
	r.inflightMu.Unlock()
	select {
	case <-running:
		r.inflightMu.Lock()
		result := r.settled
		r.inflightMu.Unlock()
		return result.outcome, result.endpoint
	case <-ctx.Done():
		return rotateRefused, ""
	}
}

// perform posts the rotate request to every configured controller and keeps
// the best outcome together with the endpoint that produced it.
func (r *exitRotator) perform(ctx context.Context) rotateResult {
	best := rotateResult{outcome: rotateRefused}
	for _, endpoint := range r.urls {
		if outcome := r.post(ctx, endpoint); outcome > best.outcome {
			best = rotateResult{outcome: outcome, endpoint: endpoint}
		}
	}
	return best
}

// post sends one rotate request and classifies the answer: 200 means the pool
// switched synchronously and the retry may go now, 202 that a background
// egress refresh was started and the caller should wait for /health to report
// it done, and anything else - including 503, where the pool has no healthy
// exit left or the refresh budget is spent - that no retry through this
// transport can use right now.
func (r *exitRotator) post(ctx context.Context, endpoint string) rotateOutcome {
	requestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exitRotationTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint, bytes.NewReader([]byte("{}")))
	if err != nil {
		return rotateRefused
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.client.Do(req)
	if err != nil {
		return rotateRefused
	}
	defer httpx.DrainAndClose(resp.Body)
	switch resp.StatusCode {
	case http.StatusOK:
		return rotateReady
	case http.StatusAccepted:
		return rotateRefreshing
	default:
		return rotateRefused
	}
}

// awaitExitRefresh polls the controller's /health until its background egress
// refresh reports done (shifter_refresh_in_flight=false), the wait budget runs
// out, or ctx is canceled. endpoint is the /rotate URL the 202 came from; its
// /health sibling lives on the same server. The backoff grows from
// exitRefreshFirst to exitRefreshPoll, and every step respects ctx, so a
// client that gives up ends the wait immediately. It reports whether a fresh
// egress is ready for a retry.
func (r *exitRotator) awaitExitRefresh(ctx context.Context, endpoint string) bool {
	healthURL := strings.TrimSuffix(endpoint, "/rotate") + "/health"
	deadline := time.Now().Add(exitRefreshWait)
	delay := exitRefreshFirst
	for {
		if ctx.Err() != nil {
			return false
		}
		if r.probeHealth(ctx, healthURL) {
			return true
		}
		if !time.Now().Add(delay).Before(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}
		delay = min(delay*2, exitRefreshPoll)
	}
}

// probeHealth asks the controller's /health whether its background egress
// refresh has finished. A missing or unparsable answer counts as not ready:
// the poll loop asks again until the wait budget is spent.
func (r *exitRotator) probeHealth(ctx context.Context, healthURL string) bool {
	requestCtx, cancel := context.WithTimeout(ctx, exitRotationTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, healthURL, nil)
	if err != nil {
		return false
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return false
	}
	defer httpx.DrainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var health struct {
		ShifterRefreshInFlight bool `json:"shifter_refresh_in_flight"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&health); err != nil {
		return false
	}
	return !health.ShifterRefreshInFlight
}

// rotateExit asks the configured controller to replace the exit behind proxy
// after status was rejected for reasons scoped to that exit, and reports
// whether the caller may retry through the same transport. immediate skips the
// hit count for a rejection that is already definitive for the address.
func (g *Gateway) rotateExit(ctx context.Context, proxy *proxyTransport, status int, immediate bool) bool {
	if g == nil || g.exitRotation == nil || proxy == nil {
		return false
	}
	var allowed bool
	if immediate {
		if status != http.StatusForbidden && status != http.StatusTooManyRequests {
			return false
		}
		if status == http.StatusForbidden && !g.exitRotation.onIPBlock {
			return false
		}
		allowed = g.exitRotation.Permit()
	} else {
		if status != http.StatusTooManyRequests {
			return false
		}
		allowed = g.exitRotation.Count()
	}
	if !allowed {
		return false
	}
	outcome, endpoint := g.exitRotation.call(ctx)
	switch outcome {
	case rotateRefused:
		g.logger.Warn("exit rotation controller refused the switch", "component", "upstream", "event", "exit_rotation_failed", "proxy", config.RedactURL(proxy.name), "status", status)
		return false
	case rotateRefreshing:
		g.logger.Warn("exit rotation controller started a background egress refresh; waiting for it", "component", "upstream", "event", "exit_rotation_refreshing", "proxy", config.RedactURL(proxy.name), "status", status)
		if !g.exitRotation.awaitExitRefresh(ctx, endpoint) {
			g.logger.Warn("background egress refresh did not become ready; not retrying through this transport", "component", "upstream", "event", "exit_rotation_refresh_timeout", "proxy", config.RedactURL(proxy.name), "status", status)
			return false
		}
		g.logger.Warn("background egress refresh finished; a fresh egress is ready", "component", "upstream", "event", "exit_rotation_refresh_ready", "proxy", config.RedactURL(proxy.name), "status", status)
	}
	// Drop the pooled tunnels this transport holds: the retry must dial the new
	// exit instead of reusing a connection that still lands on the old one.
	if proxy.client != nil {
		proxy.client.CloseIdleConnections()
	}
	if proxy.bun != nil {
		proxy.bun.CloseIdleConnections()
	}
	g.logger.Warn("rotated the proxy exit after an exit-scoped rejection", "component", "upstream", "event", "exit_rotated", "proxy", config.RedactURL(proxy.name), "status", status)
	return true
}
