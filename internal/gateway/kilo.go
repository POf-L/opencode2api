package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/identity"
	"opencode2api/internal/jsonutil"
	wire "opencode2api/internal/protocol"
	"opencode2api/internal/telemetry"
)

// kiloModelPrefix marks a model served through the Kilo channel; the ID after
// the prefix is the model name Kilo itself knows.
const kiloModelPrefix = "kilo/"

// kiloFreeModels are the models Kilo serves anonymously, verified against
// GET /api/v1/models on 2026-12-09: the fourteen models the gateway marks
// isFree=true - the kilo-auto/free router, eleven ":free"-suffixed
// community models, plus reflection/beam-contributor and
// stealth/glyph-cluster. The paid kilo-auto routers (balanced, efficient,
// frontier, small) and models no longer marked free are excluded: the channel
// exists for anonymous free access only. The list is static on purpose - the
// upstream rotates it slowly and /v1/models must answer without a network
// round-trip.
var kiloFreeModels = []string{
	"kilo-auto/free",
	"google/gemma-4-31b-it:free",
	"liquid/lfm-3-1.7b:free",
	"meta/muse-ember-1.1:free",
	"nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free",
	"nvidia/nemotron-3-ultra-550b-a55b:free",
	"nvidia/nemotron-3.5-lightning:free",
	"nvidia/nemotron-3.5-super-vl:free",
	"openrouter/free",
	"particle-ai/particle-1:free",
	"recursive/flint-v1.1:free",
	"reflection/beam-contributor",
	"scaledown/toolcall:free",
	"stealth/glyph-cluster",
}

// kiloLane serves kilo/-prefixed models through the Kilo AI gateway, an
// OpenAI-Chat-compatible upstream that grants anonymous access to its free
// models at 200 requests per hour per egress IP. The lane is shared by the
// whole gateway and manual-select only: no zen failure ever falls back onto
// it, and a model is never silently renamed onto a Kilo model (the Fallback
// and ModelMap configuration fields are parsed but not consumed).
//
// The lane holds no quota of its own: no hourly budget and no cooldown. A
// local limit could only turn a working channel away, and the one rejection
// Kilo actually sends - its hourly window on the egress address - is fixed by
// moving the egress, never by waiting. A channel-level 429 therefore asks the
// pool controller for a fresh exit and resends the request through it, up to
// retry.max_attempts, so a spent exit costs the client nothing. A 429 whose
// body answers error.type "upstream_error" is a model-level failure: it is
// relayed unchanged, because another address would answer the same way.
//
// Only when no rotation is possible - no proxy transport, no controller, a
// refused switch, or the attempts spent - is the upstream 429 relayed to the
// client, with Kilo's own message and nothing invented on top.
type kiloLane struct {
	cfg        config.KiloConfig
	logger     *slog.Logger
	transports *proxyTransports
	redactor   *config.Redactor
	// modelsMu guards the dynamic free-model snapshot refreshed from the Kilo
	// API. models holds bare model IDs (no kilo/ prefix); exposedModelIDs
	// falls back to the static kiloFreeModels list when empty.
	modelsMu sync.RWMutex
	models   []string
	// idleTimeout is the longest the upstream may stay silent before the lane
	// calls an attempt timed out. It bounds silence, never a reply's total
	// duration: a response that keeps producing output runs for as long as it
	// needs, so a long generation is never truncated mid-stream.
	idleTimeout time.Duration
	// maxAttempts is retry.max_attempts: how many addresses one client request
	// may walk while Kilo keeps rejecting the egress.
	maxAttempts int
	// stream resume settings mirror retry.stream_resume_* so interrupted Chat
	// streams can be continued instead of surfacing as a missing finish_reason.
	streamResumeEnabled     bool
	streamResumeMaxAttempts int
	// rotateExit, when non-nil, asks the pool controller to replace the egress
	// behind one transport after an exit-scoped rejection and reports whether
	// the retry is worth sending (see Gateway.rotateExit).
	rotateExit func(ctx context.Context, proxy *proxyTransport, status int, immediate bool) bool
	// proxyResult reports one attempt to the gateway's proxy health
	// bookkeeping, exactly as the zen lane does: a transport failure marks the
	// route unhealthy and starts a verifying check, and any HTTP response
	// restores it. That bookkeeping is what degrades the channel onto its next
	// configured route and what brings it back once that route answers again.
	proxyResult func(ctx context.Context, proxy *proxyTransport, status int, err error) bool
	// poolMu guards the pool snapshot read from cfg.PoolFile: exits are the
	// per-exit egress set the channel spreads over, and loadedAt is when that
	// file was last read.
	poolMu   sync.Mutex
	exits    []*kiloExit
	loadedAt time.Time
	// rr rotates the starting exit, so requests walk the pool instead of
	// landing on its first entry every time.
	rr atomic.Uint64
	// discovered holds the pooled URLs ([]string) of tunnel daemons found by
	// scanning cfg.PoolPortRange; the watcher refreshes it.
	discovered atomic.Value
}

// kiloExit is one proxy from the pool file the lane may leave through. Kilo
// grants its anonymous quota per egress IP, so each exit carries its own
// allowance and its own cooldown: a rejection on one says nothing about the
// others, and the channel keeps working while the rejected exit rests.
type kiloExit struct {
	url    string
	client *http.Client
	cool   atomic.Int64
	// fails counts consecutive transport failures. An exit that keeps failing
	// is quarantined instead of resting for a while and coming back to waste
	// another attempt's worth of dial time on every request.
	fails atomic.Int32
	dead  atomic.Bool
	// refreshed is when this exit last asked its tunnel daemon for a fresh
	// egress, so a burst of rejections shares one refresh.
	refreshed atomic.Int64
	// limited counts the consecutive 429s this exit answered, and reported is
	// when the pool controller last heard about one, so a burst is reported
	// once instead of once per request.
	limited  atomic.Int32
	reported atomic.Int64
}

// maxExitFailures is how many consecutive transport failures quarantine an
// exit until it answers a probe again.
const maxExitFailures = 3

// daemonRefreshWindow is how long one tunnel daemon's egress refresh serves
// every rejection that follows it: the refresh drops that daemon's other
// tunnels, so a burst shares one. daemonRefreshTimeout bounds the call, which
// answers once the new address is live (measured at 2.3s).
const (
	daemonRefreshWindow  = 10 * time.Second
	daemonRefreshTimeout = 10 * time.Second
)

// maxPoolAttempts bounds the attempts a pool may add on top of
// retry.max_attempts, so a large pool cannot stretch one request forever. It
// has to stay above the pool size a deployment actually runs (5 proxies plus
// ten tunnel daemons here), or the last exits are never reached.
const maxPoolAttempts = 20

// exitReportHits is the run of 429s one pool exit answers before the lane
// tells the controller, and exitReportWindow is how long that report serves:
// urpool cools the exit and refills its slot, which is the only way a pinned
// proxy comes back on a new address.
const (
	exitReportHits   = 2
	exitReportWindow = time.Minute
)

func (e *kiloExit) cooling(now time.Time) bool {
	return e.cool.Load() > now.UnixNano()
}

func (e *kiloExit) coolFor(now time.Time, d time.Duration) {
	e.cool.Store(now.Add(d).UnixNano())
}

// fail records one transport failure and reports whether that was the failure
// that quarantined the exit.
func (e *kiloExit) fail(now time.Time, cooldown time.Duration) bool {
	if e.fails.Add(1) >= maxExitFailures {
		e.dead.Store(true)
		return true
	}
	e.coolFor(now, cooldown)
	return false
}

// succeed clears the failure streak: any answer proves the exit works.
func (e *kiloExit) succeed() {
	e.fails.Store(0)
	e.dead.Store(false)
}

// clearLimit ends the run of 429s: the exit answered something else.
func (e *kiloExit) clearLimit() {
	e.limited.Store(0)
}

// kiloIdleGuard cancels one upstream attempt once the upstream has said
// nothing for the lane's idle window. Every read that produced bytes pushes
// the deadline out, so the guard measures silence only: a reply that streams
// for an hour is never cut off, while one that stalls is given up on.
type kiloIdleGuard struct {
	window time.Duration
	cancel context.CancelFunc
	mu     sync.Mutex
	timer  *time.Timer
	fired  bool
}

func newKiloIdleGuard(window time.Duration, cancel context.CancelFunc) *kiloIdleGuard {
	guard := &kiloIdleGuard{window: window, cancel: cancel}
	if window > 0 {
		guard.timer = time.AfterFunc(window, guard.expire)
	}
	return guard
}

func (g *kiloIdleGuard) expire() {
	g.mu.Lock()
	g.fired = true
	g.mu.Unlock()
	g.cancel()
}

// touch restarts the silence window after the upstream produced output.
func (g *kiloIdleGuard) touch() {
	if g.timer == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.fired {
		g.timer.Reset(g.window)
	}
}

// expired reports whether the silence, not a transport or upstream answer,
// ended the attempt.
func (g *kiloIdleGuard) expired() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fired
}

func (g *kiloIdleGuard) stop() {
	if g.timer != nil {
		g.timer.Stop()
	}
}

// kiloIdleBody reports every read that returned bytes to the attempt's idle
// guard, so only a stalled upstream reaches the window.
type kiloIdleBody struct {
	io.ReadCloser
	guard *kiloIdleGuard
}

func (b *kiloIdleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.guard.touch()
	}
	return n, err
}

// revive puts a quarantined exit back into rotation.
func (e *kiloExit) revive() {
	e.fails.Store(0)
	e.dead.Store(false)
	e.cool.Store(0)
}

// claimRefresh reports whether this exit may ask its daemon for a fresh egress
// now, and records the claim. Kilo counts its promotion quota per address, so
// a refresh is the fix for a 429; it also drops the daemon's other tunnels,
// which is why one refresh has to serve every rejection in its window.
// noteLimit records one 429 answer and returns the run of them this exit is
// on. Any answer that is not a 429 ends the run.
func (e *kiloExit) noteLimit() int32 {
	return e.limited.Add(1)
}

// claimReport reports whether the pool controller may hear about this exit now,
// and records the claim.
func (e *kiloExit) claimReport(now time.Time, window time.Duration) bool {
	last := e.reported.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < window {
		return false
	}
	return e.reported.CompareAndSwap(last, now.UnixNano())
}

func (e *kiloExit) claimRefresh(now time.Time, window time.Duration) bool {
	last := e.refreshed.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < window {
		return false
	}
	return e.refreshed.CompareAndSwap(last, now.UnixNano())
}

// kiloPoolFile is the shape of urpool's pool.json: one entry per pinned proxy,
// each carrying a ready-to-use proxy URL.
type kiloPoolFile struct {
	Proxies []struct {
		Status         string `json:"status"`
		ProxyURL       string `json:"proxy_url"`
		CooldownReason string `json:"cooldown_reason"`
	} `json:"proxies"`
}

// newKiloLane builds the lane for cfg, or nil when the channel is absent or
// disabled - the rest of the gateway then treats kilo/ models as unknown.
func newKiloLane(cfg config.Config, logger *slog.Logger, transports *proxyTransports) *kiloLane {
	if cfg.Kilo == nil || !cfg.Kilo.Enabled {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	redactor := config.SecretRedactor()
	redactor.Replace(cfg)
	lane := &kiloLane{
		cfg:                     *cfg.Kilo.Clone(),
		logger:                  logger,
		transports:              transports,
		redactor:                redactor,
		idleTimeout:             time.Duration(cfg.Retry.TimeoutSeconds) * time.Second,
		maxAttempts:             cfg.Retry.MaxAttempts,
		streamResumeEnabled:     cfg.Retry.StreamResumeEnabled,
		streamResumeMaxAttempts: cfg.Retry.StreamResumeMaxAttempts,
	}
	if _, _, ok := lane.cfg.PortRange(); ok {
		// A daemon started later joins the pool on the next scan: no config
		// change, no restart.
		go lane.watchDaemonPorts()
	}
	return lane
}

// watchDaemonPorts rescans the configured port range for tunnel daemons and
// keeps the discovered set fresh for the pool.
func (k *kiloLane) watchDaemonPorts() {
	for {
		k.scanDaemonPorts()
		time.Sleep(time.Duration(max(k.cfg.PoolRefreshSeconds, 1)) * time.Second)
	}
}

// scanDaemonPorts probes /health on every port of the range in parallel and
// stores the ones that answer as pool endpoints. A daemon that stopped
// answering drops out of the set on the next scan.
func (k *kiloLane) scanDaemonPorts() {
	start, end, ok := k.cfg.PortRange()
	if !ok {
		k.discovered.Store([]string(nil))
		return
	}
	urls := make([]string, 0, end-start+1)
	var mu sync.Mutex
	var wait sync.WaitGroup
	// A daemon that is carrying a large upload answers /health a beat later
	// than an idle one; a probe that gives up that quickly drops a working exit
	// from the pool for a whole refresh interval.
	client := &http.Client{Timeout: 3 * time.Second}
	for port := start; port <= end; port++ {
		wait.Add(1)
		go func(port int) {
			defer wait.Done()
			url := fmt.Sprintf("http://127.0.0.1:%d", port)
			resp, err := client.Get(url + "/health")
			if err != nil {
				return
			}
			resp.Body.Close()
			if resp.StatusCode/100 != 2 {
				return
			}
			mu.Lock()
			urls = append(urls, url)
			mu.Unlock()
		}(port)
	}
	wait.Wait()
	slices.Sort(urls)
	previous, _ := k.discovered.Load().([]string)
	k.discovered.Store(urls)
	if len(previous) != len(urls) || !slices.Equal(previous, urls) {
		k.logger.Info("kilo daemon scan refreshed the tunnel set", "component", "kilo", "event", "kilo_daemon_scan", "tunnels", len(urls), "ports", urls)
	}
}

// isDaemonExit reports whether the exit is one of the tunnel daemons found by
// the port scan. A daemon owns the egress behind it and can move to a fresh
// address on demand, unlike a pinned proxy that can only rest.
func (k *kiloLane) isDaemonExit(raw string) bool {
	if k == nil {
		return false
	}
	discovered, ok := k.discovered.Load().([]string)
	if !ok {
		return false
	}
	target := strings.TrimSuffix(raw, "/")
	for _, candidate := range discovered {
		if strings.TrimSuffix(candidate, "/") == target {
			return true
		}
	}
	return false
}

// refreshDaemonEgress asks a tunnel daemon to move the egress behind it to a
// fresh address and reports whether the daemon now serves a new one. Kilo's
// promotion quota is counted per egress address, so this is what lets a
// rejected daemon exit answer the retry instead of resting for its cooldown.
func (k *kiloLane) refreshDaemonEgress(ctx context.Context, raw string) bool {
	requestCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), daemonRefreshTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, strings.TrimSuffix(raw, "/")+"/refresh-egress", bytes.NewReader([]byte("{}")))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	return resp.StatusCode/100 == 2
}

// reportExitLimit tells the pool controller which exit answered a 429. The
// controller owns the addresses behind the pool: it can cool that exit and
// pin a replacement, which the lane cannot do from a pinned proxy URL.
func (k *kiloLane) reportExitLimit(raw string) {
	if k == nil || k.cfg.Report429URL == "" {
		return
	}
	payload, err := json.Marshal(map[string]string{"target": raw})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), daemonRefreshTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, k.cfg.Report429URL, bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		k.logger.Warn("kilo pool exit limit report failed", "component", "kilo", "event", "kilo_exit_report_failed", "error", err.Error())
		return
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	k.logger.Warn("kilo pool exit limit reported to the controller", "component", "kilo", "event", "kilo_exit_reported", "exit", exitLabel(raw), "status", resp.StatusCode)
}

// currentModels returns the dynamic model snapshot, or the static
// kiloFreeModels fallback when no snapshot has been loaded yet.
func (k *kiloLane) currentModels() []string {
	if k == nil {
		return nil
	}
	k.modelsMu.RLock()
	models := append([]string(nil), k.models...)
	k.modelsMu.RUnlock()
	if len(models) > 0 {
		return models
	}
	return append([]string(nil), kiloFreeModels...)
}

// setModels replaces the dynamic model snapshot. Invalid or empty input keeps
// the previous snapshot so a failed refresh never wipes the catalog.
func (k *kiloLane) setModels(models []string) bool {
	seen := make(map[string]struct{}, len(models))
	clean := make([]string, 0, len(models))
	for _, model := range models {
		model = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(model), kiloModelPrefix))
		if model == "" {
			continue
		}
		if _, ok := seen[model]; ok {
			continue
		}
		seen[model] = struct{}{}
		clean = append(clean, model)
	}
	if len(clean) == 0 {
		return false
	}
	slices.Sort(clean)
	k.modelsMu.Lock()
	k.models = clean
	k.modelsMu.Unlock()
	return true
}

// exposedModelIDs lists the Kilo free models with the kilo/ prefix, or nil
// when the channel is absent or expose_models is off. The models are
// manual-select: they appear in /v1/models so a client can pick one by name,
// and never enter a rotation order.
func (k *kiloLane) exposedModelIDs() []string {
	if k == nil || !k.cfg.Exposing() {
		return nil
	}
	models := k.currentModels()
	ids := make([]string, 0, len(models))
	for _, model := range models {
		ids = append(ids, kiloModelPrefix+model)
	}
	slices.Sort(ids)
	return ids
}

// refreshModels fetches Kilo's model list and updates the dynamic free-model
// snapshot. It returns the number of free models loaded. On any failure the
// previous snapshot (or the static fallback) remains in effect.
func (k *kiloLane) refreshModels(ctx context.Context) (int, error) {
	if k == nil || !k.cfg.Enabled {
		return 0, nil
	}
	endpoint := strings.TrimRight(k.cfg.BaseURL, "/") + "/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "opencode2api-kilo-sync/1.0")
	if key := strings.TrimSpace(k.cfg.APIKey); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, fmt.Errorf("kilo models endpoint returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var document struct {
		Data []struct {
			ID     string `json:"id"`
			IsFree bool   `json:"isFree"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(&document); err != nil {
		return 0, err
	}
	models := make([]string, 0, len(document.Data))
	for _, entry := range document.Data {
		if entry.IsFree && strings.TrimSpace(entry.ID) != "" {
			models = append(models, entry.ID)
		}
	}
	if !k.setModels(models) {
		return 0, fmt.Errorf("kilo models endpoint returned no free models")
	}
	k.modelsMu.RLock()
	n := len(k.models)
	k.modelsMu.RUnlock()
	return n, nil
}

// pick returns the transport and client for one attempt: the first healthy
// proxy route, or the first route when none is healthy, or the default client
// when no route is configured. The channel shares the gateway's egress - and
// its exit IP, which is what Kilo's hourly limit counts - instead of opening a
// direct connection behind its back. The transport comes back so a rejection
// can rotate the address behind it.
func (k *kiloLane) pick() (*proxyTransport, *http.Client) {
	if k.transports != nil {
		for _, transport := range k.transports.items {
			if transport.healthy.Load() {
				return transport, transport.client
			}
		}
		if len(k.transports.items) > 0 {
			transport := k.transports.items[0]
			return transport, transport.client
		}
	}
	return nil, http.DefaultClient
}

// poolExits returns the pool's healthy exits, re-reading the pool file at most
// once per refresh interval. Clients are reused across reloads, so tunnels to
// an unchanged exit survive a rewrite of the file.
func (k *kiloLane) poolExits(now time.Time) []*kiloExit {
	if k == nil {
		return nil
	}
	_, _, scansPorts := k.cfg.PortRange()
	if k.cfg.PoolFile == "" && len(k.cfg.PoolEndpoints) == 0 && !scansPorts {
		// Nothing to read from: keep whatever exits were seeded directly.
		return k.exits
	}
	k.poolMu.Lock()
	defer k.poolMu.Unlock()
	refresh := time.Duration(max(k.cfg.PoolRefreshSeconds, 1)) * time.Second
	if !k.loadedAt.IsZero() && now.Sub(k.loadedAt) < refresh {
		return k.exits
	}
	k.loadedAt = now
	known := make(map[string]*kiloExit, len(k.exits))
	for _, exit := range k.exits {
		known[exit.url] = exit
	}
	exits := make([]*kiloExit, 0, len(k.exits)+len(k.cfg.PoolEndpoints))
	seen := make(map[string]bool, len(k.exits)+len(k.cfg.PoolEndpoints))
	add := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" || seen[raw] {
			return
		}
		seen[raw] = true
		if exit, ok := known[raw]; ok {
			exits = append(exits, exit)
			return
		}
		client, err := poolExitClient(raw)
		if err != nil {
			return
		}
		exits = append(exits, &kiloExit{url: raw, client: client})
	}
	// Static endpoints and the daemons found by the port scan join the same
	// rotation as the pool file's exits, with no primary: every egress carries
	// its share.
	for _, raw := range k.cfg.PoolEndpoints {
		add(raw)
	}
	if discovered, ok := k.discovered.Load().([]string); ok {
		for _, raw := range discovered {
			add(raw)
		}
	}
	if k.cfg.PoolFile != "" {
		if data, err := os.ReadFile(k.cfg.PoolFile); err == nil {
			var document kiloPoolFile
			if err := json.Unmarshal(data, &document); err == nil {
				for _, entry := range document.Proxies {
					if !k.exitUsable(entry.Status, entry.CooldownReason) {
						continue
					}
					add(entry.ProxyURL)
				}
			}
		}
		// A read or parse failure keeps the endpoints and whatever the last
		// good read produced: a refill rewriting the file must not strand the
		// channel on the gateway's configured routes.
	}
	if len(exits) == 0 {
		return k.exits
	}
	k.exits = exits
	for _, exit := range exits {
		if exit.dead.Load() {
			// Probe in the background: a quarantined exit returns to rotation
			// as soon as it answers again, without a restart and without
			// holding up the request that triggered this refresh.
			go k.probeExit(exit)
		}
	}
	return k.exits
}

// exitUsable reports whether a pool entry may carry this channel's traffic. An
// entry urpool only rested because Zen hit its own rate limit is still a usable
// address for Kilo, whose quota is counted separately; every other non-healthy
// state stays out.
func (k *kiloLane) exitUsable(status, cooldownReason string) bool {
	switch status {
	case "", "healthy":
		return true
	case "cooldown":
		return k.cfg.PoolCooledStatus && cooldownReason == "429"
	default:
		return false
	}
}

// probeExit re-tests one quarantined exit and revives it when it answers.
func (k *kiloLane) probeExit(exit *kiloExit) {
	if !exit.dead.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(k.cfg.BaseURL, "/")+"/models", nil)
	if err != nil {
		return
	}
	resp, err := exit.client.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return
	}
	exit.revive()
	k.logger.Info("kilo pool exit answers again; back in rotation", "component", "kilo", "event", "kilo_exit_revived", "exit", exitLabel(exit.url))
}

// poolExitClient builds the client for one pool exit: the proxy the pool file
// hands out, with the same redirect refusal the gateway's own transports use.
func poolExitClient(raw string) (*http.Client, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return nil, errors.New("invalid pool proxy url")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = http.ProxyURL(parsed)
	transport.MaxIdleConnsPerHost = 64
	transport.IdleConnTimeout = 120 * time.Second
	// A tunnel that cannot be dialled must cost seconds, not the default
	// half-minute: a request walks several exits and a dead one should not eat
	// the budget of the attempts that follow.
	transport.DialContext = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSHandshakeTimeout = 5 * time.Second
	// No header deadline: the lane's idle guard owns the wait for a first
	// answer, so a slow model that thinks for minutes is not cut off here.
	transport.ResponseHeaderTimeout = 0
	return &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// exitLabel names one pool exit for logs without its credential: the proxy URL
// a pool file hands out carries a token in its userinfo.
func exitLabel(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return "pool-exit"
	}
	return parsed.Scheme + "://" + parsed.Host
}

// nextExit picks the next pool exit in round-robin order, skipping the ones
// resting in their own cooldown, or nil when the pool has none left. Walking
// the pool is what spreads the channel's request rate over its exits instead
// of spending one exit's per-IP quota on everybody.
func (k *kiloLane) nextExit(now time.Time) *kiloExit {
	exits := k.poolExits(now)
	if len(exits) == 0 {
		return nil
	}
	start := int(k.rr.Add(1) % uint64(len(exits)))
	for offset := 0; offset < len(exits); offset++ {
		exit := exits[(start+offset)%len(exits)]
		if !exit.dead.Load() && !exit.cooling(now) {
			return exit
		}
	}
	return nil
}

// pooled reports whether the channel runs a balanced pool. With a pool, a
// rejection is answered by resting the exit that sent it; asking the controller
// to replace the shared egress instead would delete an exit the pool still
// needs - urpool drops a reported proxy for hours, so rotating on every
// exhausted round shrinks the pool instead of widening it.
func (k *kiloLane) pooled() bool {
	_, _, scans := k.cfg.PortRange()
	return k.cfg.PoolFile != "" || len(k.cfg.PoolEndpoints) > 0 || scans
}

// waitExit waits up to budget for a resting pool exit to come back and returns
// it, or nil when none frees up in time. It is what keeps a request on the pool
// instead of falling back to the gateway's shared route the moment every exit
// is resting.
func (k *kiloLane) waitExit(now time.Time, budget time.Duration) *kiloExit {
	exits := k.poolExits(now)
	var soonest time.Time
	for _, exit := range exits {
		at := time.Unix(0, exit.cool.Load())
		if at.After(now) && (soonest.IsZero() || at.Before(soonest)) {
			soonest = at
		}
	}
	if soonest.IsZero() {
		return nil
	}
	wait := soonest.Sub(now)
	if wait > budget {
		wait = budget
	}
	if wait > 0 {
		time.Sleep(wait)
	}
	return k.nextExit(time.Now())
}

// exitCooldown is how long a rejected or failed pool exit rests.
func (k *kiloLane) exitCooldown() time.Duration {
	return time.Duration(max(k.cfg.ExitCooldownSeconds, 1)) * time.Second
}

// rotate moves the egress behind transport to a fresh address after Kilo
// rejected it. A channel-level 429 is an hourly quota on the address, so it is
// definitive for that exit rather than a burst: the controller may skip its
// hit count and switch at once.
func (k *kiloLane) rotate(ctx context.Context, transport *proxyTransport, status int) bool {
	if k == nil || k.rotateExit == nil || transport == nil {
		return false
	}
	return k.rotateExit(ctx, transport, status, true)
}

// doKiloRequest performs one upstream attempt for the given encoded Chat body.
// It selects an exit/transport like handle(), sends the request, and applies
// basic transport-failure bookkeeping. It does not perform 429/5xx retry
// policy; the caller decides whether to retry.
func (k *kiloLane) doKiloRequest(ctx context.Context, endpoint string, encoded []byte, ids identity.RequestIDs, requested string, attempt int) (*http.Response, error) {
	now := time.Now()
	exit := k.nextExit(now)
	var transport *proxyTransport
	var client *http.Client
	if exit != nil {
		client = exit.client
	} else {
		transport, client = k.pick()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if k.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+k.cfg.APIKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		if exit != nil {
			exit.fail(now, k.exitCooldown())
		}
		if k.proxyResult != nil && exit == nil {
			k.proxyResult(ctx, transport, 0, err)
		}
		return nil, err
	}
	if exit == nil && k.proxyResult != nil {
		k.proxyResult(ctx, transport, resp.StatusCode, nil)
	}
	if exit != nil {
		exit.succeed()
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			exit.coolFor(now, k.exitCooldown())
		}
	}
	return resp, nil
}

type kiloStreamResumer struct {
	k             *kiloLane
	clientCtx     context.Context
	idleWindow    time.Duration
	ids           identity.RequestIDs
	requested     string
	upstreamModel string
	originalBody  []byte
	endpoint      string
	attemptOffset int
}

func (r *kiloStreamResumer) ResumeSegment(partial, reasoning string) (io.Reader, error) {
	if r.clientCtx == nil {
		return nil, errors.New("stream continuation requires request state")
	}
	if err := r.clientCtx.Err(); err != nil {
		return nil, err
	}
	if r.idleWindow <= 0 {
		return nil, errors.New("stream continuation idle window is disabled")
	}
	body, err := buildContinuationBody(r.originalBody, partial, reasoning)
	if err != nil {
		return nil, err
	}
	maxAttempts := max(r.k.maxAttempts, 1)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := r.clientCtx.Err(); err != nil {
			return nil, err
		}
		ctx, cancelTimeout := context.WithCancel(context.WithoutCancel(r.clientCtx))
		stopClient := context.AfterFunc(r.clientCtx, func() { cancelTimeout() })
		guard := newKiloIdleGuard(r.idleWindow, cancelTimeout)
		resp, err := r.k.doKiloRequest(ctx, r.endpoint, body, r.ids, r.requested, r.attemptOffset+attempt)
		stopClient()
		if err != nil {
			guard.stop()
			cancelTimeout()
			if errors.Is(err, context.Canceled) && r.clientCtx.Err() != nil {
				return nil, r.clientCtx.Err()
			}
			if guard.expired() {
				return nil, fmt.Errorf("the kilo upstream produced no output for %s", r.idleWindow)
			}
			if attempt < maxAttempts {
				continue
			}
			return nil, err
		}
		if resp == nil || resp.Body == nil || resp.StatusCode/100 != 2 || !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			guard.stop()
			if resp != nil && resp.Body != nil {
				io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
				resp.Body.Close()
			}
			cancelTimeout()
			if attempt < maxAttempts {
				continue
			}
			return nil, errors.New("stream continuation did not return a successful SSE response")
		}
		guard.touch()
		idleBody := &kiloIdleBody{ReadCloser: resp.Body, guard: guard}
		buffered := bufio.NewReader(idleBody)
		prefix, readErr := readFirstEvent(buffered)
		if readErr != nil {
			idleBody.Close()
			guard.stop()
			cancelTimeout()
			if guard.expired() {
				return nil, fmt.Errorf("the kilo upstream produced no output for %s", r.idleWindow)
			}
			if attempt < maxAttempts {
				continue
			}
			return nil, readErr
		}
		r.attemptOffset += attempt
		if r.k.logger != nil {
			r.k.logger.Info("kilo stream continued", "component", "kilo", "event", "kilo_stream_continued", "request_id", r.ids.Request, "model", r.requested, "attempt", r.attemptOffset)
		}
		reader := wire.RenameStreamModel(io.MultiReader(bytes.NewReader(prefix), buffered), r.upstreamModel, r.requested)
		return &kiloContinuationBody{Reader: reader, body: idleBody, cancel: cancelTimeout, guard: guard}, nil
	}
	return nil, errors.New("stream continuation failed")
}

func (r *kiloStreamResumer) ResumeSkipped(reason string) {
	if r.k.logger != nil {
		r.k.logger.Debug("kilo stream continuation skipped", "component", "kilo", "event", "kilo_stream_continuation_skipped", "request_id", r.ids.Request, "model", r.requested, "reason", reason)
	}
}

type kiloContinuationBody struct {
	io.Reader
	body   io.ReadCloser
	cancel context.CancelFunc
	guard  *kiloIdleGuard
	once   sync.Once
}

func (b *kiloContinuationBody) Close() error {
	var err error
	b.once.Do(func() {
		b.guard.stop()
		b.cancel()
		err = b.body.Close()
	})
	return err
}

// handle serves one inference request for a kilo/-prefixed model: convert the
// request to OpenAI Chat, send it to the Kilo upstream, and translate the reply
// back into the client's protocol. A channel-level 429 rotates the exit and
// resends through the fresh address; every other rejection is relayed. The
// client asked for the kilo/ alias, so the reply names it, not the upstream
// model.
func (k *kiloLane) handle(w http.ResponseWriter, r *http.Request, external wire.Protocol, payload map[string]any, requested string) {
	upstream := strings.TrimPrefix(requested, kiloModelPrefix)
	meta := telemetry.MetaFromRequest(r)
	if meta != nil {
		meta.Model = requested
		meta.Tier = "kilo"
		meta.Protocol = wire.Chat
	}
	ids := identity.DeriveRequestIDs(r, payload, callerScope(r.Context()))
	if meta != nil {
		meta.Request = ids.Request
		meta.Session = ids.Session
	}
	stream := jsonutil.BoolAt(payload, "stream")
	prepared, err := wire.PrepareRequest(external, wire.Chat, payload, k.cfg.BaseURL)
	if err != nil {
		wire.WriteError(w, external, http.StatusBadRequest, "prepare kilo upstream request: "+err.Error(), "invalid_request_error", ids.Request)
		return
	}
	prepared["model"] = upstream
	encoded, err := jsonutil.Marshal(prepared)
	if err != nil {
		wire.WriteError(w, external, http.StatusBadRequest, "request contains unsupported JSON values", "invalid_request_error", ids.Request)
		return
	}
	endpoint := strings.TrimSuffix(k.cfg.BaseURL, "/") + "/chat/completions"
	attempts := max(k.maxAttempts, 1)
	// One pass over the pool has to fit inside one request. Retry attempts
	// below the number of exits strand the ones the round-robin reaches last:
	// measured 2026-12-05, 34 of 65 failures during a 429 burst never tried the
	// tunnel daemon that was answering 68% of what it was given.
	if pooled := len(k.poolExits(time.Now())); pooled+1 > attempts {
		attempts = min(pooled+1, maxPoolAttempts)
	}
	// A model-level rejection is the provider's own limit: the same route can
	// answer after a short pause, so it is retried in place a couple of times
	// instead of walking the pool.
	// Each attempt carries its own idle guard, so a rotation between attempts
	// does not eat the silence window of the retry it enables. The cancels and
	// guards are deferred to the end of the request, because the winning
	// attempt streams its body through this scope.
	var cancels []context.CancelFunc
	var guards []*kiloIdleGuard
	// preferred carries an exit that just fixed its own egress into the next
	// attempt, so the retry leaves through the address that was refreshed.
	var preferred *kiloExit
	// strippedReasoning remembers the one recovery this lane may take on a 400:
	// dropping replayed reasoning context and asking again.
	strippedReasoning := false
	defer func() {
		for _, guard := range guards {
			guard.stop()
		}
		for _, cancel := range cancels {
			cancel()
		}
	}()
	for attempt := 1; attempt <= attempts; attempt++ {
		if meta != nil {
			meta.Attempts = attempt
		}
		now := time.Now()
		exitNode := k.nextExit(now)
		if preferred != nil {
			exitNode = preferred
			preferred = nil
		}
		var transport *proxyTransport
		var client *http.Client
		if exitNode != nil {
			client = exitNode.client
		} else {
			// Every exit is resting: give the soonest one a moment rather than
			// spending the request on the shared route. The last attempt goes
			// straight to that route, which always answers something.
			if attempt < attempts {
				exitNode = k.waitExit(now, 1500*time.Millisecond)
			}
			if exitNode != nil {
				client = exitNode.client
			} else {
				// The pool has no exit left to spread over, so fall back to the
				// gateway's configured routes and their own health bookkeeping.
				transport, client = k.pick()
			}
		}
		attemptCtx, cancel := context.WithCancel(r.Context())
		cancels = append(cancels, cancel)
		guard := newKiloIdleGuard(k.idleTimeout, cancel)
		guards = append(guards, guard)
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, endpoint, bytes.NewReader(encoded))
		if err != nil {
			wire.WriteError(w, external, http.StatusBadRequest, "invalid kilo endpoint configuration", "invalid_request_error", ids.Request)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if k.cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+k.cfg.APIKey)
		}
		resp, err := client.Do(req)
		if err != nil {
			if guard.expired() {
				// The upstream said nothing for the whole idle window. That
				// silence is the verdict: resting the exit would blame a route
				// that may be fine, and walking the pool would spend another
				// window on each exit.
				k.logger.Warn("kilo upstream stayed silent past the idle window", "component", "kilo", "event", "kilo_idle_timeout", "request_id", ids.Request, "model", requested, "attempt", attempt, "idle_timeout_seconds", k.idleTimeout.Seconds())
				wire.WriteError(w, external, http.StatusGatewayTimeout, fmt.Sprintf("the kilo upstream produced no output for %s", k.idleTimeout), "upstream_timeout", ids.Request)
				return
			}
			if exitNode != nil {
				// One exit's failure is that exit's own business: rest it, and
				// quarantine it once it keeps failing, so a dead tunnel cannot
				// spend every later request's dial time.
				if exitNode.fail(now, k.exitCooldown()) {
					k.logger.Warn("kilo pool exit quarantined after repeated failures", "component", "kilo", "event", "kilo_exit_quarantined", "request_id", ids.Request, "model", requested, "attempt", attempt, "exit", exitLabel(exitNode.url), "error", err)
				} else {
					k.logger.Warn("kilo pool exit failed; moving to the next exit", "component", "kilo", "event", "kilo_exit_failed", "request_id", ids.Request, "model", requested, "attempt", attempt, "exit", exitLabel(exitNode.url), "error", err)
				}
				if attempt < attempts && r.Context().Err() == nil {
					continue
				}
			}
			if k.proxyResult != nil {
				k.proxyResult(r.Context(), transport, 0, err)
			}
			// A route that failed at the transport level is what the next
			// configured route exists for: with the failure on the board, pick
			// leaves through the healthy one. With a pool configured the retry
			// goes there first, so one more attempt is always worth it; with
			// nowhere else to go, stop instead of spending the remaining
			// attempts on the same dead route.
			if next, _ := k.pick(); (next != nil && next != transport && attempt < attempts && r.Context().Err() == nil) || (k.pooled() && attempt < attempts && r.Context().Err() == nil) {
				k.logger.Warn("kilo upstream route failed; failing over to the next proxy", "component", "kilo", "event", "kilo_route_failed_over", "request_id", ids.Request, "model", requested, "attempt", attempt, "proxy", config.RedactURL(transport.name), "error", err)
				continue
			}
			k.logger.Warn("kilo upstream request failed", "component", "kilo", "event", "kilo_upstream_error", "request_id", ids.Request, "model", requested, "attempt", attempt, "error", err)
			wire.WriteError(w, external, http.StatusBadGateway, "the kilo upstream could not be reached: "+k.redactor.String(err.Error()), "upstream_error", ids.Request)
			return
		}
		// The headers prove the upstream answered; from here the body's own
		// reads push the silence window out.
		guard.touch()
		resp.Body = &kiloIdleBody{ReadCloser: resp.Body, guard: guard}
		if exitNode == nil && k.proxyResult != nil {
			// Any HTTP answer proves the route works, which restores a proxy an
			// earlier failure had taken out of rotation.
			k.proxyResult(r.Context(), transport, resp.StatusCode, nil)
		}
		if exitNode != nil {
			exitNode.succeed()
			if resp.StatusCode != http.StatusTooManyRequests {
				exitNode.clearLimit()
			}
			k.logger.Debug("kilo pool exit answered", "component", "kilo", "event", "kilo_exit_answered", "request_id", ids.Request, "model", requested, "attempt", attempt, "status", resp.StatusCode, "exit", exitLabel(exitNode.url))
		}
		w.Header().Set("x-request-id", ids.Request)
		if resp.StatusCode == http.StatusTooManyRequests {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
			resp.Body.Close()
			// Either class of 429 says this node cannot serve right now: the
			// channel's own quota for the address is spent, or the upstream
			// capacity its region is routed into is full. Measured 2026-12-01,
			// the same model answered 429 on one address and 200 on another at
			// the same instant, so the answer to both is a different node.
			modelLevel := kilo429IsModelLevel(body)
			event := "kilo_rate_limited"
			if modelLevel {
				event = "kilo_model_level_429"
			}
			if exitNode != nil {
				if attempt < attempts && r.Context().Err() == nil && k.isDaemonExit(exitNode.url) && exitNode.claimRefresh(now, daemonRefreshWindow) && k.refreshDaemonEgress(r.Context(), exitNode.url) {
					// A tunnel daemon owns the address behind it: moving it is what
					// Kilo's per-address quota needs, and it is cheaper than resting
					// an exit that can fix itself. The retry leaves through it.
					k.logger.Warn("kilo tunnel daemon moved to a fresh egress; retrying through it", "component", "kilo", "event", "kilo_exit_refreshed", "request_id", ids.Request, "model", requested, "attempt", attempt, "exit", exitLabel(exitNode.url))
					preferred = exitNode
					continue
				}
				exitNode.coolFor(now, k.exitCooldown())
				if !modelLevel && exitNode.noteLimit() >= exitReportHits && exitNode.claimReport(now, exitReportWindow) {
					// The controller can replace a pinned exit; this lane cannot. One
					// burst must not thrash the pool, so a run of rejections is
					// reported once, off the request's own path.
					go k.reportExitLimit(exitNode.url)
				}
				k.logger.Warn("kilo pool exit cannot serve right now; trying the next exit", "component", "kilo", "event", event, "request_id", ids.Request, "model", requested, "attempt", attempt, "exit", exitLabel(exitNode.url))
				if attempt < attempts && r.Context().Err() == nil {
					continue
				}
			} else if attempt < attempts && r.Context().Err() == nil && k.rotate(r.Context(), transport, resp.StatusCode) {
				k.logger.Warn("kilo upstream rate limited the egress; rotated the exit and retrying", "component", "kilo", "event", "kilo_rate_limited_rotated", "request_id", ids.Request, "model", requested, "attempt", attempt)
				continue
			}
			k.logger.Warn("kilo upstream rate limited the egress; relaying the 429", "component", "kilo", "event", event, "request_id", ids.Request, "model", requested, "attempt", attempt)
			k.writeUpstreamErrorBody(w, external, resp.StatusCode, body, ids.Request)
			return
		}
		if resp.StatusCode == http.StatusBadRequest && !strippedReasoning {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			// A client that replays reasoning_details can be refused once the
			// router lands the turn on another upstream provider: an encrypted
			// thought signature only validates at the one that issued it. The
			// reasoning is advice, not part of the question, so drop it and ask
			// again rather than fail a turn the model could still answer.
			if reduced, changed := stripReplayedReasoning(encoded); changed && kiloRejectsReplayedReasoning(raw) {
				encoded = reduced
				strippedReasoning = true
				k.logger.Warn("kilo rejected the replayed reasoning context; retrying without it", "component", "kilo", "event", "kilo_reasoning_stripped", "request_id", ids.Request, "model", requested, "attempt", attempt)
				if attempt < attempts && r.Context().Err() == nil {
					continue
				}
			}
			k.writeUpstreamErrorBody(w, external, resp.StatusCode, raw, ids.Request)
			return
		}
		if resp.StatusCode/100 != 2 {
			if resp.StatusCode >= 500 && attempt < attempts && r.Context().Err() == nil {
				// A 5xx is Kilo's edge or the model's provider having a bad
				// moment, not a verdict on the request: rest this exit and let
				// the retry leave through another one.
				if exitNode != nil {
					exitNode.coolFor(now, k.exitCooldown())
				}
				io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
				resp.Body.Close()
				k.logger.Warn("kilo upstream answered a server error; retrying through another exit", "component", "kilo", "event", "kilo_exit_upstream_error", "request_id", ids.Request, "model", requested, "attempt", attempt, "status", resp.StatusCode)
				continue
			}
			k.writeUpstreamError(w, external, resp, ids.Request)
			return
		}
		if stream {
			if meta != nil {
				meta.Stream = true
			}
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			streamBody := wire.RenameStreamModel(resp.Body, upstream, requested)
			var usage wire.Usage
			var reported bool
			if external == wire.Chat {
				streamWriter := w
				if flusher, ok := w.(http.Flusher); ok {
					streamWriter = &deferredStreamWriter{ResponseWriter: w, flusher: flusher, status: resp.StatusCode}
				}
				var resumer wire.StreamResumer
				if k.streamResumeEnabled {
					resumer = &kiloStreamResumer{
						k:             k,
						clientCtx:     r.Context(),
						idleWindow:    k.idleTimeout,
						ids:           ids,
						requested:     requested,
						upstreamModel: upstream,
						originalBody:  encoded,
						endpoint:      endpoint,
						attemptOffset: attempt,
					}
				}
				usage, reported, err = wire.ForwardStreamResumable(r.Context(), streamWriter, streamBody, wire.Chat, requested, resumer, k.streamResumeMaxAttempts)
			} else {
				w.WriteHeader(resp.StatusCode)
				usage, reported, err = wire.TranscodeStream(r.Context(), w, streamBody, wire.Chat, external, requested)
			}
			resp.Body.Close()
			if meta != nil {
				meta.Usage, meta.UsageReported = usage, reported
				if err != nil && wire.ClientCanceled(r.Context(), err) {
					meta.Outcome = "client_canceled"
				} else if err != nil {
					meta.Outcome = "stream_error"
					meta.StreamError = err.Error()
				}
			}
			if err != nil && !wire.ClientCanceled(r.Context(), err) && !errors.Is(err, context.Canceled) {
				exit := ""
				if exitNode != nil {
					exit = exitLabel(exitNode.url)
				} else if transport != nil {
					exit = config.RedactURL(transport.name)
				}
				k.logger.Warn("kilo downstream stream ended with an error", "component", "kilo", "event", "kilo_stream_failed", "request_id", ids.Request, "model", requested, "attempt", attempt, "exit", exit, "stream_resume_enabled", k.streamResumeEnabled, "stream_resume_max_attempts", k.streamResumeMaxAttempts, "error", err)
			}
			return
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, (64<<20)+1))
		resp.Body.Close()
		if err != nil {
			if guard.expired() {
				k.logger.Warn("kilo upstream stopped answering inside the reply", "component", "kilo", "event", "kilo_idle_timeout", "request_id", ids.Request, "model", requested, "attempt", attempt, "idle_timeout_seconds", k.idleTimeout.Seconds())
				wire.WriteError(w, external, http.StatusGatewayTimeout, fmt.Sprintf("the kilo upstream produced no output for %s", k.idleTimeout), "upstream_timeout", ids.Request)
				return
			}
			wire.WriteError(w, external, http.StatusBadGateway, "failed to read kilo response", "upstream_error", ids.Request)
			return
		}
		if len(body) > 64<<20 {
			wire.WriteError(w, external, http.StatusBadGateway, "kilo response exceeds 64 MiB", "upstream_error", ids.Request)
			return
		}
		usage, reported := wire.ResponseUsage(wire.Chat, body)
		if meta != nil {
			meta.Usage, meta.UsageReported = usage, reported
		}
		if external != wire.Chat {
			body, err = wire.ConvertResponse(wire.Chat, external, body)
			if err != nil {
				k.logger.Warn("kilo response protocol conversion failed", "component", "kilo", "event", "kilo_conversion_failed", "request_id", ids.Request, "model", requested, "target_protocol", external, "error", err)
				wire.WriteError(w, external, http.StatusBadGateway, "unsupported kilo response", "upstream_error", ids.Request)
				return
			}
		}
		// The reply names the upstream model; the client asked for the kilo/
		// alias, so put that name back before answering.
		var document map[string]any
		if json.Unmarshal(body, &document) == nil {
			document["model"] = requested
			if rewritten, marshalErr := jsonutil.Marshal(document); marshalErr == nil {
				body = rewritten
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
		return
	}
}

// writeUpstreamError relays a non-2xx Kilo answer in the client's protocol,
// keeping the upstream status and message, redacted like every other
// upstream error the gateway forwards.
func (k *kiloLane) writeUpstreamError(w http.ResponseWriter, external wire.Protocol, resp *http.Response, requestID string) {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	k.writeUpstreamErrorBody(w, external, resp.StatusCode, body, requestID)
}

// writeUpstreamErrorBody is writeUpstreamError for a body already read from
// the upstream, so the 429 classifier and the relay share one read.
func (k *kiloLane) writeUpstreamErrorBody(w http.ResponseWriter, external wire.Protocol, status int, body []byte, requestID string) {
	message := http.StatusText(status)
	var value map[string]any
	if json.Unmarshal(body, &value) == nil {
		message = jsonutil.FirstString(jsonutil.StringAt(value, "error", "message"), jsonutil.StringAt(value, "message"), message)
		// Kilo wraps a provider rejection in a bare "Provider returned error"
		// and keeps the reason the client can act on in error.metadata.raw.
		if raw := jsonutil.StringAt(value, "error", "metadata", "raw"); raw != "" && strings.EqualFold(strings.TrimSpace(message), "Provider returned error") {
			message = firstSentence(raw)
		}
	}
	wire.WriteError(w, external, status, k.redactor.String(message), "upstream_error", requestID)
}

// firstSentence keeps the actionable opening of a provider's explanation and
// drops the boilerplate that follows it.
func firstSentence(text string) string {
	text = strings.TrimSpace(text)
	if idx := strings.IndexAny(text, ".\n"); idx > 0 {
		return strings.TrimSpace(text[:idx+1])
	}
	return text
}

// kilo429IsModelLevel reports whether a 429 body blames the model's own
// upstream provider instead of this egress. Kilo fronts OpenRouter, so the two
// shapes are:
//
//   - error.type "upstream_error" - the provider failure it sends for some
//     models;
//   - error.code 429 with error.metadata.raw naming "<model> is temporarily
//     rate-limited upstream" - OpenRouter's provider limit, which is scoped to
//     the model, not to the address the request left through.
//
// Rotating an exit cannot fix either: every address gets the same answer, so
// the request is retried on the same route instead of spending the pool. An
// unparseable body or any other 429 stays channel-level, the conservative
// default that keeps the pool spread working for genuine IP limits.
//
// The anonymous promotion limit is the exception. Kilo wraps it in the same
// error.type "upstream_error" it uses for provider failures, but the quota it
// names is counted per egress IP - the same model answered 200 through another
// exit at the same instant - so it stays channel-level and the lane rotates.
func kilo429IsModelLevel(body []byte) bool {
	var value struct {
		Error struct {
			Type     string          `json:"type"`
			Code     json.RawMessage `json:"code"`
			Message  string          `json:"message"`
			Metadata struct {
				Raw          string `json:"raw"`
				ProviderName string `json:"provider_name"`
			} `json:"metadata"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &value) != nil {
		return false
	}
	if kiloPromotionLimit(value.Error.Code, value.Error.Message) {
		return false
	}
	if value.Error.Type == "upstream_error" {
		return true
	}
	if value.Error.Metadata.ProviderName != "" || value.Error.Metadata.Raw != "" {
		return true
	}
	return strings.Contains(string(body), "temporarily rate-limited upstream")
}

// Kilo's anonymous free promotion answers a 429 that is really a per-IP quota:
// the body names it in the string error.code when it sends one, and always in
// the message. Its wording is stable enough to match on the opening sentence,
// which is the only marker left when error.code is null.
const (
	kiloPromotionLimitCode    = "PROMOTION_MODEL_LIMIT_REACHED"
	kiloPromotionLimitMessage = "Sign up for free to continue"
)

// kiloPromotionLimit reports whether the rejection is the promotion quota, so
// the caller rotates the exit instead of treating the model as exhausted.
func kiloPromotionLimit(code json.RawMessage, message string) bool {
	if len(code) > 0 {
		var text string
		if json.Unmarshal(code, &text) == nil && strings.EqualFold(strings.TrimSpace(text), kiloPromotionLimitCode) {
			return true
		}
	}
	return strings.Contains(message, kiloPromotionLimitMessage)
}

// kiloRejectsReplayedReasoning reports whether an upstream 400 blames the
// reasoning context a client replayed rather than the request itself. Kilo
// answers with the provider's own wording ("Thought signature is not valid",
// "corrupted thought signature", "encrypted_content was not issued to this
// caller"), so the markers cover the routes it proxies.
func kiloRejectsReplayedReasoning(body []byte) bool {
	lower := strings.ToLower(string(body))
	for _, marker := range []string{"thought signature", "encrypted reasoning", "reasoning encrypted", "reasoning_details", "encrypted_content", "reasoning content"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// stripReplayedReasoning removes reasoning_details from every message of a Chat
// Completions body and leaves the rest of the request byte-identical in meaning.
// It reports whether anything was removed.
func stripReplayedReasoning(encoded []byte) ([]byte, bool) {
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil {
		return encoded, false
	}
	messages, ok := payload["messages"].([]any)
	if !ok {
		return encoded, false
	}
	stripped := false
	for _, entry := range messages {
		message, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if _, present := message["reasoning_details"]; present {
			delete(message, "reasoning_details")
			stripped = true
		}
	}
	if !stripped {
		return encoded, false
	}
	reduced, err := json.Marshal(payload)
	if err != nil {
		return encoded, false
	}
	return reduced, true
}
