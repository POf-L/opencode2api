package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"opencode2api/internal/config"
	wire "opencode2api/internal/protocol"
)

// kiloCompletion is the OpenAI chat completion a fake Kilo answers with.
const kiloCompletion = `{"id":"chatcmpl-kilo","object":"chat.completion","created":1730000000,"model":"kilo-auto/free","choices":[{"index":0,"message":{"role":"assistant","content":"pong"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`

// kiloTestConfig writes a minimal gateway configuration whose kilo section is
// kiloJSON, and loads it the way production does - through config.Load, so the
// defaults and the validation run for real.
func kiloTestConfig(t *testing.T, kiloJSON string) config.Config {
	t.Helper()
	document := `{
  "listen": "127.0.0.1:18080",
  "server_keys": ["sk-kilo-test"],
  "anonymous": true,
  "upstream": {"zen": "https://opencode.ai/zen", "go": "https://opencode.ai/zen/go", "anonymous": "https://opencode.ai/inference"},
  "models": {"refresh_seconds": 300, "protocols": {}},
  "retry": {"max_attempts": 1, "timeout_seconds": 30},
  "logging": {"level": "info", "ring_size": 200},
  "webui": {"enabled": false, "listen": "127.0.0.1:18081", "session_ttl_minutes": 720},
  "kilo": ` + kiloJSON + "}"
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return cfg
}

// fakeKilo stands in for the Kilo gateway: it counts requests and records the
// last request body and Authorization header it saw.
type fakeKilo struct {
	mu       sync.Mutex
	requests int
	lastBody string
	auth     string
	status   int
	body     string
}

func (fake *fakeKilo) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	fake.mu.Lock()
	fake.requests++
	fake.lastBody = string(body)
	fake.auth = r.Header.Get("Authorization")
	status, response := fake.status, fake.body
	fake.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(response))
}

func (fake *fakeKilo) count() int {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	return fake.requests
}

func (fake *fakeKilo) lastRequest() (string, string) {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	return fake.lastBody, fake.auth
}

// newKiloTestServer builds a gateway for cfg and serves it.
func newKiloTestServer(t *testing.T, cfg config.Config) *httptest.Server {
	t.Helper()
	gateway, err := New(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}
	server := httptest.NewServer(gateway.Handler())
	t.Cleanup(server.Close)
	return server
}

// kiloPost posts payload to path with the test server key and returns the
// response with its body decoded.
func kiloPost(t *testing.T, server *httptest.Server, path, payload string) (*http.Response, map[string]any) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("x-api-key", "sk-kilo-test")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("post %s: %v", path, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s response: %v", path, err)
	}
	var document map[string]any
	_ = json.Unmarshal(body, &document)
	return response, document
}

func kiloModelIDs(t *testing.T, server *httptest.Server) []string {
	t.Helper()
	request, err := http.NewRequest(http.MethodGet, server.URL+"/v1/models", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("x-api-key", "sk-kilo-test")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var document struct {
		Data []struct {
			ID      string `json:"id"`
			OwnedBy string `json:"owned_by"`
		} `json:"data"`
	}
	if err := json.NewDecoder(response.Body).Decode(&document); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(document.Data))
	for _, entry := range document.Data {
		ids = append(ids, entry.ID)
		if strings.HasPrefix(entry.ID, "kilo/") && entry.OwnedBy != "kilo" {
			t.Fatalf("kilo model %s owned_by %q", entry.ID, entry.OwnedBy)
		}
	}
	return ids
}

func TestKiloModelsExposed(t *testing.T) {
	cfg := kiloTestConfig(t, `{"enabled": true, "base_url": "http://127.0.0.1:9", "budget_per_hour": 5, "expose_models": true}`)
	server := newKiloTestServer(t, cfg)
	ids := kiloModelIDs(t, server)
	exposed := 0
	for _, id := range ids {
		if strings.HasPrefix(id, "kilo/") {
			exposed++
		}
	}
	if exposed != len(kiloFreeModels) {
		t.Fatalf("exposed %d kilo models, want %d", exposed, len(kiloFreeModels))
	}
	found := false
	for _, id := range ids {
		if id == "kilo/kilo-auto/free" {
			found = true
		}
	}
	if !found {
		t.Fatal("kilo/kilo-auto/free missing from /v1/models")
	}
}

func TestKiloModelsHiddenWhenNotExposed(t *testing.T) {
	cfg := kiloTestConfig(t, `{"enabled": true, "base_url": "http://127.0.0.1:9", "budget_per_hour": 5, "expose_models": false}`)
	server := newKiloTestServer(t, cfg)
	for _, id := range kiloModelIDs(t, server) {
		if strings.HasPrefix(id, "kilo/") {
			t.Fatalf("kilo model %q exposed despite expose_models=false", id)
		}
	}
}

// TestKiloChatRoutingAndNoLocalQuota pins both halves of the channel contract:
// kilo/ aliases route to Kilo and come back under their alias, and the lane
// holds no quota of its own - a configured budget_per_hour is ignored, so the
// channel never turns a client away on its own account.
func TestKiloChatRoutingAndNoLocalQuota(t *testing.T) {
	fake := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	cfg := kiloTestConfig(t, fmt.Sprintf(`{"enabled": true, "base_url": %q, "budget_per_hour": 2}`, upstream.URL))
	server := newKiloTestServer(t, cfg)
	for i := 0; i < 3; i++ {
		response, document := kiloPost(t, server, "/v1/chat/completions", `{"model": "kilo/kilo-auto/free", "messages": [{"role": "user", "content": "ping"}]}`)
		if response.StatusCode != http.StatusOK {
			t.Fatalf("request %d: status %d, body %v", i+1, response.StatusCode, document)
		}
		if document["model"] != "kilo/kilo-auto/free" {
			t.Fatalf("reply model %v, want the kilo/ alias", document["model"])
		}
		choices, _ := document["choices"].([]any)
		if len(choices) != 1 {
			t.Fatalf("reply choices %v", document["choices"])
		}
	}
	if fake.count() != 3 {
		t.Fatalf("upstream saw %d requests, want 3: the lane throttled itself", fake.count())
	}
	// The upstream got the model without the kilo/ prefix and no credential:
	// the channel is anonymous.
	lastBody, auth := fake.lastRequest()
	var sent map[string]any
	if err := json.Unmarshal([]byte(lastBody), &sent); err != nil {
		t.Fatalf("upstream body is not JSON: %v", err)
	}
	if sent["model"] != "kilo-auto/free" {
		t.Fatalf("upstream model %v, want kilo-auto/free", sent["model"])
	}
	if auth != "" {
		t.Fatalf("anonymous channel sent Authorization %q", auth)
	}
}

// TestKiloStripsReplayedReasoningOn400 pins the recovery path for a client that
// replays encrypted reasoning: Kilo refuses the replayed signature once the
// router lands the turn on another upstream provider, so the lane drops
// reasoning_details and asks again instead of failing the turn.
func TestKiloStripsReplayedReasoningOn400(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(body))
		first := len(bodies) == 1
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if first {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"The request contains invalid encrypted reasoning.","type":"invalid_request_error"}}`))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	cfg := kiloTestConfig(t, fmt.Sprintf(`{"enabled": true, "base_url": %q}`, upstream.URL))
	cfg.Retry.MaxAttempts = 2
	server := newKiloTestServer(t, cfg)
	response, document := kiloPost(t, server, "/v1/chat/completions", `{"model":"kilo/kilo-auto/free","messages":[{"role":"user","content":"ping"},{"role":"assistant","content":"pong","reasoning_details":[{"type":"reasoning.encrypted","data":"c2ln"}]},{"role":"user","content":"again"}]}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d, body %v", response.StatusCode, document)
	}
	mu.Lock()
	seen := append([]string(nil), bodies...)
	mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("upstream saw %d requests, want the retry: %v", len(seen), seen)
	}
	if !strings.Contains(seen[0], "reasoning_details") {
		t.Fatalf("first attempt dropped the replayed reasoning: %s", seen[0])
	}
	if strings.Contains(seen[1], "reasoning_details") {
		t.Fatalf("retry still carried reasoning_details: %s", seen[1])
	}
	var retried map[string]any
	if err := json.Unmarshal([]byte(seen[1]), &retried); err != nil {
		t.Fatalf("retry body is not JSON: %v", err)
	}
	messages, _ := retried["messages"].([]any)
	if len(messages) != 3 {
		t.Fatalf("retry messages %v", retried["messages"])
	}
	assistant, _ := messages[1].(map[string]any)
	if assistant["content"] != "pong" {
		t.Fatalf("retry lost the assistant content: %v", assistant)
	}
}

// kiloRotationLane builds a lane that answers through one fake transport and
// records every rotation it asks for. rotate decides whether the controller
// grants a fresh address.
func kiloRotationLane(t *testing.T, baseURL string, maxAttempts int, rotate func(*proxyTransport) bool) (*kiloLane, *int) {
	t.Helper()
	rotations := 0
	lane := &kiloLane{
		cfg:    config.KiloConfig{BaseURL: baseURL},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		transports: &proxyTransports{items: []*proxyTransport{{
			name:   "http://127.0.0.1:1",
			client: http.DefaultClient,
		}}},
		redactor:    config.SecretRedactor(),
		idleTimeout: 10 * time.Second,
		maxAttempts: maxAttempts,
	}
	lane.rotateExit = func(_ context.Context, proxy *proxyTransport, status int, immediate bool) bool {
		rotations++
		if proxy == nil || status != http.StatusTooManyRequests {
			t.Errorf("rotation asked for proxy %v status %d", proxy, status)
		}
		if !immediate {
			t.Error("a channel-level 429 must rotate at once, not wait on the hit count")
		}
		return rotate(proxy)
	}
	return lane, &rotations
}

// kiloLaneCall drives one non-streaming chat request through the lane and
// returns the recorder it answered on.
func kiloLaneCall(t *testing.T, lane *kiloLane) *httptest.ResponseRecorder {
	t.Helper()
	payload := map[string]any{
		"model":    "kilo/kilo-auto/free",
		"messages": []any{map[string]any{"role": "user", "content": "ping"}},
	}
	recorder := httptest.NewRecorder()
	lane.handle(recorder, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), wire.Chat, payload, "kilo/kilo-auto/free")
	return recorder
}

// kiloRateLimitBody is Kilo's channel-level anonymous 429.
const kiloRateLimitBody = `{"error":{"message":"Rate limit exceeded for free models. Please try again later.","code":429}}`

// kiloPromotionLimitBody is Kilo's anonymous promotion quota 429. It is
// counted per egress IP but rides in error.type "upstream_error", the shape
// the lane otherwise treats as a model-level failure.
const kiloPromotionLimitBody = `{"error":{"code":"PROMOTION_MODEL_LIMIT_REACHED","message":"Sign up for free to continue and explore 500 other models. Takes 2 minutes, no credit card required. Or come back later.","param":null,"type":"upstream_error"}}`

// TestKiloRateLimitRotatesTheExitAndRetries pins the 2026-11-30 change: a
// channel-level 429 moves the egress and the client's request is resent
// through the fresh address, so the client never sees the rejection.
func TestKiloRateLimitRotatesTheExitAndRetries(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(kiloRateLimitBody))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	lane, rotations := kiloRotationLane(t, upstream.URL, 3, func(*proxyTransport) bool { return true })
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", recorder.Code, recorder.Body.String())
	}
	if calls != 2 {
		t.Fatalf("upstream saw %d requests, want 2: the retry did not follow the rotation", calls)
	}
	if *rotations != 1 {
		t.Fatalf("rotated %d times, want 1", *rotations)
	}
	var document map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &document); err != nil {
		t.Fatalf("reply is not JSON: %v", err)
	}
	if document["model"] != "kilo/kilo-auto/free" {
		t.Fatalf("reply model %v, want the kilo/ alias", document["model"])
	}
}

// TestKiloPromotionLimitRotatesTheExitEndToEnd pins the behaviour behind the
// classified body: a promotion 429 wrapped in error.type "upstream_error" must
// cool the exit that sent it and let the retry leave through another one,
// instead of relaying the 429 to the client.
func TestKiloPromotionLimitRotatesTheExitEndToEnd(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(kiloPromotionLimitBody))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	lane, rotations := kiloRotationLane(t, upstream.URL, 3, func(*proxyTransport) bool { return true })
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", recorder.Code, recorder.Body.String())
	}
	if calls != 2 {
		t.Fatalf("upstream saw %d requests, want 2: the retry did not follow the rotation", calls)
	}
	if *rotations != 1 {
		t.Fatalf("rotated %d times, want 1", *rotations)
	}
}

// TestKiloRateLimitRelayedWhenNoFreshExit keeps the honest floor: when the
// controller cannot move the egress, the upstream 429 is relayed with its own
// message, and the next request still goes upstream - the lane parks nothing.
func TestKiloRateLimitRelayedWhenNoFreshExit(t *testing.T) {
	fake := &fakeKilo{status: http.StatusTooManyRequests, body: kiloRateLimitBody}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	lane, _ := kiloRotationLane(t, upstream.URL, 3, func(*proxyTransport) bool { return false })
	for i := 0; i < 2; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusTooManyRequests {
			t.Fatalf("request %d: status %d, want the relayed 429", i+1, recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), "Rate limit exceeded") {
			t.Fatalf("request %d: relayed body %q lost the upstream text", i+1, recorder.Body.String())
		}
	}
	if fake.count() != 2 {
		t.Fatalf("upstream saw %d requests, want 2: the lane parked itself after a 429", fake.count())
	}
}

// TestKiloRateLimitStopsAtTheAttemptBudget bounds the walk: a channel that
// keeps rejecting fresh addresses gets retry.max_attempts tries and no more.
func TestKiloRateLimitStopsAtTheAttemptBudget(t *testing.T) {
	fake := &fakeKilo{status: http.StatusTooManyRequests, body: kiloRateLimitBody}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	lane, rotations := kiloRotationLane(t, upstream.URL, 2, func(*proxyTransport) bool { return true })
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want the relayed 429", recorder.Code)
	}
	if fake.count() != 2 {
		t.Fatalf("upstream saw %d requests, want the attempt budget of 2", fake.count())
	}
	if *rotations != 1 {
		t.Fatalf("rotated %d times, want 1: the last attempt has no retry to fund", *rotations)
	}
}

func TestKiloAnthropicConversion(t *testing.T) {
	fake := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	cfg := kiloTestConfig(t, fmt.Sprintf(`{"enabled": true, "base_url": %q, "budget_per_hour": 5}`, upstream.URL))
	server := newKiloTestServer(t, cfg)
	response, document := kiloPost(t, server, "/v1/messages", `{"model": "kilo/kilo-auto/free", "max_tokens": 32, "messages": [{"role": "user", "content": "ping"}]}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d, body %v", response.StatusCode, document)
	}
	if document["model"] != "kilo/kilo-auto/free" {
		t.Fatalf("reply model %v, want the kilo/ alias", document["model"])
	}
	content, _ := document["content"].([]any)
	if len(content) == 0 {
		t.Fatalf("anthropic reply has no content blocks: %v", document)
	}
	block, _ := content[0].(map[string]any)
	if block["text"] != "pong" {
		t.Fatalf("anthropic reply text %v", block["text"])
	}
	// The upstream received OpenAI Chat, not Anthropic.
	lastBody, _ := fake.lastRequest()
	var sent map[string]any
	if err := json.Unmarshal([]byte(lastBody), &sent); err != nil {
		t.Fatal(err)
	}
	if _, ok := sent["messages"].([]any); !ok {
		t.Fatalf("upstream body is not OpenAI Chat: %v", sent)
	}
	if sent["model"] != "kilo-auto/free" {
		t.Fatalf("upstream model %v", sent["model"])
	}
}

// TestKiloModelLevel429KeepsTheLaneOpen pins the 2026-11-30 incident fix: a
// model-level provider failure answers 429 with error.type "upstream_error",
// and that must not park the whole channel.
func TestKiloModelLevel429KeepsTheLaneOpen(t *testing.T) {
	fake := &fakeKilo{status: http.StatusTooManyRequests, body: `{"error":{"code":null,"message":"Provider returned error","param":null,"type":"upstream_error"}}`}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	cfg := kiloTestConfig(t, fmt.Sprintf(`{"enabled": true, "base_url": %q, "budget_per_hour": 5}`, upstream.URL))
	server := newKiloTestServer(t, cfg)
	for i := 0; i < 2; i++ {
		response, document := kiloPost(t, server, "/v1/chat/completions", `{"model": "kilo/scaledown/toolcall:free", "messages": [{"role": "user", "content": "ping"}]}`)
		if response.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("request %d: status %d, want the relayed 429", i+1, response.StatusCode)
		}
		errorValue, _ := document["error"].(map[string]any)
		message, _ := errorValue["message"].(string)
		if !strings.Contains(message, "Provider returned error") {
			t.Fatalf("request %d: relayed message %q lost the upstream text", i+1, message)
		}
		if strings.Contains(message, "cooling down") {
			t.Fatalf("request %d: message %q names a cooldown that must not exist", i+1, message)
		}
	}
	// The model-level 429 must not park the lane: both requests reached the
	// upstream instead of the second one hitting a local cooldown.
	if fake.count() != 2 {
		t.Fatalf("upstream saw %d requests, want 2: a model-level 429 parked the lane", fake.count())
	}
}

// newKiloRotationServer builds a gateway whose Kilo channel leaves through a
// forwarding proxy in front of kiloURL, and whose exit rotation points at
// controllerURL - so a Kilo 429 in the test takes the same path it takes in
// production.
func newKiloRotationServer(t *testing.T, kiloURL, controllerURL string, maxAttempts int) *httptest.Server {
	t.Helper()
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		outgoing, err := http.NewRequest(r.Method, r.URL.String(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outgoing.Header = r.Header.Clone()
		response, err := http.DefaultTransport.RoundTrip(outgoing)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		for name, values := range response.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, response.Body)
	}))
	t.Cleanup(proxy.Close)
	document := fmt.Sprintf(`{
  "listen": "127.0.0.1:18080",
  "server_keys": ["sk-kilo-test"],
  "anonymous": true,
  "upstream": {"zen": "https://opencode.ai/zen", "go": "https://opencode.ai/zen/go", "anonymous": "https://opencode.ai/inference"},
  "models": {"refresh_seconds": 300, "protocols": {}},
  "retry": {"max_attempts": %d, "timeout_seconds": 30},
  "proxies": [%q],
  "exit_rotation": {"urls": [%q], "min_hits": 1, "window_seconds": 30, "rotate_on_ip_block": true},
  "logging": {"level": "info", "ring_size": 200},
  "webui": {"enabled": false, "listen": "127.0.0.1:18081", "session_ttl_minutes": 720},
  "kilo": {"enabled": true, "base_url": %q}
}`, maxAttempts, proxy.URL, controllerURL, kiloURL)
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return newKiloTestServer(t, cfg)
}

// TestKiloRateLimitRotatesThroughTheController exercises the whole path at the
// gateway: Kilo answers 429, the pool controller switches the exit, and the
// client's own request is answered 200 without ever seeing the rejection.
func TestKiloRateLimitRotatesThroughTheController(t *testing.T) {
	var mu sync.Mutex
	upstreamCalls, rotations := 0, 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		upstreamCalls++
		first := upstreamCalls == 1
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if first {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(kiloRateLimitBody))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		rotations++
		mu.Unlock()
		// 200 means the controller switched the pool synchronously.
		w.WriteHeader(http.StatusOK)
	}))
	defer controller.Close()
	server := newKiloRotationServer(t, upstream.URL, controller.URL+"/rotate", 3)
	response, body := kiloPost(t, server, "/v1/chat/completions", `{"model": "kilo/kilo-auto/free", "messages": [{"role": "user", "content": "ping"}]}`)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d, body %v: the client saw the 429", response.StatusCode, body)
	}
	if body["model"] != "kilo/kilo-auto/free" {
		t.Fatalf("reply model %v, want the kilo/ alias", body["model"])
	}
	mu.Lock()
	defer mu.Unlock()
	if upstreamCalls != 2 {
		t.Fatalf("upstream saw %d requests, want 2: the retry did not follow the rotation", upstreamCalls)
	}
	if rotations != 1 {
		t.Fatalf("controller asked %d times, want 1", rotations)
	}
}

// TestKiloBurstOf429sSharesOneRotation pins the burst behaviour: when several
// requests hit the exhausted exit together, the ones that lose the race wait
// for the rotation already running instead of answering 429, so every client
// still gets its answer and the controller is asked once.
func TestKiloBurstOf429sSharesOneRotation(t *testing.T) {
	var mu sync.Mutex
	rotated := false
	limited := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		reject := !rotated
		if reject {
			limited++
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if reject {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(kiloRateLimitBody))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	rotations := 0
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A real pool switch takes a moment, which is the window the race
		// lives in.
		time.Sleep(250 * time.Millisecond)
		mu.Lock()
		rotations++
		rotated = true
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer controller.Close()
	server := newKiloRotationServer(t, upstream.URL, controller.URL+"/rotate", 3)

	const clients = 8
	statuses := make([]int, clients)
	errors := make([]error, clients)
	var wait sync.WaitGroup
	for i := 0; i < clients; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			request, err := http.NewRequest(http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(`{"model": "kilo/kilo-auto/free", "messages": [{"role": "user", "content": "ping"}]}`))
			if err != nil {
				errors[i] = err
				return
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("x-api-key", "sk-kilo-test")
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				errors[i] = err
				return
			}
			defer response.Body.Close()
			_, _ = io.Copy(io.Discard, response.Body)
			statuses[i] = response.StatusCode
		}(i)
	}
	wait.Wait()
	for i := 0; i < clients; i++ {
		if errors[i] != nil {
			t.Fatalf("client %d: %v", i+1, errors[i])
		}
		if statuses[i] != http.StatusOK {
			t.Fatalf("client %d: status %d: a burst leaked a 429 to the client", i+1, statuses[i])
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if rotations != 1 {
		t.Fatalf("controller rotated %d times, want 1: the losers of the race rotated again instead of sharing it", rotations)
	}
	if limited == 0 {
		t.Fatal("no request was rate limited; the burst did not exercise the race")
	}
}

// roundTripFunc is an http.RoundTripper driven by a function, so a test route
// can fail at the transport level without a listener.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestKiloTransportFailureFailsOverToTheNextRoute pins the degradation path: a
// route that dies at the transport level is reported to the gateway's proxy
// health bookkeeping, and the same client request leaves through the next
// configured route instead of failing with 502.
func TestKiloTransportFailureFailsOverToTheNextRoute(t *testing.T) {
	fake := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	deadAttempts := 0
	dead := &proxyTransport{name: "http://127.0.0.1:1", client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		deadAttempts++
		return nil, context.DeadlineExceeded
	})}}
	alive := &proxyTransport{name: "http://127.0.0.1:2", client: http.DefaultClient}
	dead.healthy.Store(true)
	alive.healthy.Store(true)
	lane := &kiloLane{
		cfg:         config.KiloConfig{BaseURL: upstream.URL},
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		transports:  &proxyTransports{items: []*proxyTransport{dead, alive}},
		redactor:    config.SecretRedactor(),
		idleTimeout: 10 * time.Second,
		maxAttempts: 2,
	}
	lane.proxyResult = func(_ context.Context, proxy *proxyTransport, status int, err error) bool {
		if err != nil {
			if proxy != dead {
				t.Errorf("transport failure reported against %q", proxy.name)
			}
			proxy.healthy.Store(false)
			return true
		}
		proxy.healthy.Store(true)
		return false
	}
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s", recorder.Code, recorder.Body.String())
	}
	if deadAttempts != 1 {
		t.Fatalf("the dead route was tried %d times, want 1", deadAttempts)
	}
	if dead.healthy.Load() {
		t.Fatal("the dead route stayed healthy")
	}
	if fake.count() != 1 {
		t.Fatalf("upstream saw %d requests through the healthy route, want 1", fake.count())
	}
	// The route answers again, so the bookkeeping restores it and traffic
	// returns to the primary without any operator action.
	dead.healthy.Store(true)
	if transport, _ := lane.pick(); transport != dead {
		t.Fatalf("pick chose %q after the primary recovered, want the primary", transport.name)
	}
}

// TestKiloTransportFailureStopsWithoutAnotherRoute keeps the single-route
// case honest: nothing to fail over to means one attempt and a 502, not a walk
// through the same dead route.
func TestKiloTransportFailureStopsWithoutAnotherRoute(t *testing.T) {
	deadAttempts := 0
	dead := &proxyTransport{name: "http://127.0.0.1:1", client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		deadAttempts++
		return nil, context.DeadlineExceeded
	})}}
	dead.healthy.Store(true)
	lane := &kiloLane{
		cfg:         config.KiloConfig{BaseURL: "http://127.0.0.1:9"},
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		transports:  &proxyTransports{items: []*proxyTransport{dead}},
		redactor:    config.SecretRedactor(),
		idleTimeout: 10 * time.Second,
		maxAttempts: 3,
	}
	lane.proxyResult = func(_ context.Context, proxy *proxyTransport, status int, err error) bool {
		if err != nil {
			proxy.healthy.Store(false)
		}
		return err != nil
	}
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", recorder.Code)
	}
	if deadAttempts != 1 {
		t.Fatalf("the dead route was tried %d times, want 1", deadAttempts)
	}
}

// newCountingProxy starts a forwarding HTTP proxy and returns it with a
// counter of the requests that left through it.
func newCountingProxy(t *testing.T) (*httptest.Server, *int32) {
	t.Helper()
	hits := new(int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(hits, 1)
		outgoing, err := http.NewRequest(r.Method, r.URL.String(), r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outgoing.Header = r.Header.Clone()
		response, err := http.DefaultTransport.RoundTrip(outgoing)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		for name, values := range response.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, response.Body)
	}))
	t.Cleanup(server.Close)
	return server, hits
}

// writeKiloPoolFile writes a urpool-shaped pool file naming proxies.
func writeKiloPoolFile(t *testing.T, proxies ...string) string {
	t.Helper()
	entries := make([]string, 0, len(proxies))
	for _, proxy := range proxies {
		entries = append(entries, fmt.Sprintf(`{"status": "healthy", "proxy_url": %q}`, proxy))
	}
	path := filepath.Join(t.TempDir(), "pool.json")
	if err := os.WriteFile(path, []byte(`{"proxies": [`+strings.Join(entries, ",")+`]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// newPoolLane builds a lane that leaves through the pool file alone.
func newPoolLane(t *testing.T, baseURL, poolFile string, maxAttempts int) *kiloLane {
	t.Helper()
	return &kiloLane{
		cfg: config.KiloConfig{
			BaseURL:             baseURL,
			PoolFile:            poolFile,
			PoolRefreshSeconds:  1,
			ExitCooldownSeconds: 60,
		},
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor:    config.SecretRedactor(),
		idleTimeout: 10 * time.Second,
		maxAttempts: maxAttempts,
	}
}

// TestKiloSpreadsRequestsOverThePool pins the pool behaviour: with several
// exits available, consecutive requests walk the pool instead of landing on one
// address, so one exit's per-IP quota is not spent on everybody.
func TestKiloSpreadsRequestsOverThePool(t *testing.T) {
	fake := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	first, firstHits := newCountingProxy(t)
	second, secondHits := newCountingProxy(t)
	lane := newPoolLane(t, upstream.URL, writeKiloPoolFile(t, first.URL, second.URL), 3)
	for i := 0; i < 4; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, body %s", i+1, recorder.Code, recorder.Body.String())
		}
	}
	if got := atomic.LoadInt32(firstHits); got != 2 {
		t.Fatalf("first exit served %d requests, want 2", got)
	}
	if got := atomic.LoadInt32(secondHits); got != 2 {
		t.Fatalf("second exit served %d requests, want 2", got)
	}
}

// TestKiloRejectedExitRestsWhileOthersServe pins the per-exit cooldown: a 429
// from one pool exit rests that exit and the same client request is answered
// through another one, so the channel keeps working while that exit recovers.
func TestKiloRejectedExitRestsWhileOthersServe(t *testing.T) {
	limited := &fakeKilo{status: http.StatusTooManyRequests, body: kiloRateLimitBody}
	limitedUpstream := httptest.NewServer(http.HandlerFunc(limited.serve))
	defer limitedUpstream.Close()
	healthy := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	healthyUpstream := httptest.NewServer(http.HandlerFunc(healthy.serve))
	defer healthyUpstream.Close()
	// The lane asks one base URL; the two exits are told apart by the proxy
	// they leave through, so point both at the same fake and reject by exit:
	// the first proxy forwards to a rejecting upstream, the second to a healthy
	// one.
	rejectProxy, rejectHits := newCountingProxyTo(t, limitedUpstream.URL)
	acceptProxy, acceptHits := newCountingProxyTo(t, healthyUpstream.URL)
	lane := newPoolLane(t, healthyUpstream.URL, writeKiloPoolFile(t, rejectProxy.URL, acceptProxy.URL), 3)
	// Two requests, whichever exit each one starts on: the rejected exit takes
	// one of them, rests, and the client is answered through the other.
	for i := 0; i < 2; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, body %s: the request did not survive a rejected exit", i+1, recorder.Code, recorder.Body.String())
		}
	}
	if got := atomic.LoadInt32(rejectHits); got != 1 {
		t.Fatalf("the rejected exit served %d requests, want 1", got)
	}
	if got := atomic.LoadInt32(acceptHits); got != 2 {
		t.Fatalf("the healthy exit served %d requests, want 2", got)
	}
	now := time.Now()
	for _, exit := range lane.poolExits(now) {
		if strings.Contains(exit.url, rejectProxy.URL) && !exit.cooling(now) {
			t.Fatal("the rejected exit was not rested")
		}
	}
}

// newCountingProxyTo is newCountingProxy with a fixed destination, so a test
// can give two exits different answers for the same request.
func newCountingProxyTo(t *testing.T, destination string) (*httptest.Server, *int32) {
	t.Helper()
	hits := new(int32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(hits, 1)
		outgoing, err := http.NewRequest(r.Method, destination, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outgoing.Header = r.Header.Clone()
		response, err := http.DefaultTransport.RoundTrip(outgoing)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer response.Body.Close()
		for name, values := range response.Header {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, response.Body)
	}))
	t.Cleanup(server.Close)
	return server, hits
}

// TestKiloReusesExitsOnlyZenRateLimited pins the per-channel accounting: an
// address urpool rested because Zen hit its own limit still serves Kilo, while
// an address cooled for any other reason stays out.
func TestKiloReusesExitsOnlyZenRateLimited(t *testing.T) {
	poolFile := filepath.Join(t.TempDir(), "pool.json")
	document := `{"proxies": [
  {"status": "healthy", "proxy_url": "http://127.0.0.1:18090"},
  {"status": "cooldown", "cooldown_reason": "429", "proxy_url": "http://127.0.0.1:18092"},
  {"status": "cooldown", "cooldown_reason": "dead", "proxy_url": "http://127.0.0.1:18093"}
]}`
	if err := os.WriteFile(poolFile, []byte(document), 0o600); err != nil {
		t.Fatal(err)
	}
	lane := newPoolLane(t, "http://127.0.0.1:9", poolFile, 3)
	if got := len(lane.poolExits(time.Now())); got != 1 {
		t.Fatalf("without the flag %d exits, want 1", got)
	}
	lane.cfg.PoolCooledStatus = true
	lane.loadedAt = time.Time{}
	got := lane.poolExits(time.Now())
	urls := make([]string, 0, len(got))
	for _, exit := range got {
		urls = append(urls, exit.url)
	}
	if len(urls) != 2 || urls[0] != "http://127.0.0.1:18090" && urls[0] != "http://127.0.0.1:18092" {
		t.Fatalf("with the flag %v, want the healthy exit and the Zen-cooled one", urls)
	}
	for _, url := range urls {
		if strings.HasSuffix(url, ":18093") {
			t.Fatalf("an exit cooled for a dead tunnel stayed in the pool: %v", urls)
		}
	}
}

// TestKiloPortRangeFindsTunnelDaemons pins the self-extension: a daemon that
// answers /health inside the configured range joins the pool without a config
// change, and a port that answers nothing stays out.
func TestKiloPortRangeFindsTunnelDaemons(t *testing.T) {
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok": true}`))
	}))
	defer daemon.Close()
	parsed, err := url.Parse(daemon.URL)
	if err != nil {
		t.Fatal(err)
	}
	lane := newPoolLane(t, "http://127.0.0.1:9", "", 3)
	lane.cfg.PoolPortRange = parsed.Port() + "-" + parsed.Port()
	lane.scanDaemonPorts()
	discovered, _ := lane.discovered.Load().([]string)
	if len(discovered) != 1 || discovered[0] != "http://127.0.0.1:"+parsed.Port() {
		t.Fatalf("discovered %v, want the daemon at %s", discovered, parsed.Port())
	}
	exits := lane.poolExits(time.Now())
	if len(exits) != 1 || exits[0].url != discovered[0] {
		t.Fatalf("pool exits %v, want the discovered daemon", exits)
	}
}

// TestKiloPortRangeRejectsBadValues keeps a typo from silently disabling the
// scan.
func TestKiloPortRangeRejectsBadValues(t *testing.T) {
	bad := config.KiloConfig{PoolPortRange: "18090-18000"}
	if _, _, ok := bad.PortRange(); ok {
		t.Fatal("a reversed range was accepted")
	}
	bad = config.KiloConfig{PoolPortRange: "18090-18200"}
	if _, _, ok := bad.PortRange(); ok {
		t.Fatal("a range wider than the scan budget was accepted")
	}
	good := config.KiloConfig{PoolPortRange: "18090-18099"}
	start, end, ok := good.PortRange()
	if !ok || start != 18090 || end != 18099 {
		t.Fatalf("range %d-%d ok=%v", start, end, ok)
	}
	single := config.KiloConfig{PoolPortRange: "18090"}
	if start, end, ok := single.PortRange(); !ok || start != 18090 || end != 18090 {
		t.Fatalf("single port %d-%d ok=%v", start, end, ok)
	}
}

// TestKiloProviderLimitRotatesOnTheFallbackRoute pins the unified rule: with no
// pool exit left, a provider-level 429 asks the controller for a new node the
// same way a channel-level one does, then retries.
func TestKiloProviderLimitRotatesOnTheFallbackRoute(t *testing.T) {
	calls := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"scaledown/toolcall:free is temporarily rate-limited upstream. Please retry shortly.","provider_name":"Particle AI","provider_error_code":"fleet_capacity_exhausted"}}}`))
			return
		}
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	lane, rotations := kiloRotationLane(t, upstream.URL, 4, func(*proxyTransport) bool { return true })
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s: the fallback rotation did not recover", recorder.Code, recorder.Body.String())
	}
	if calls != 2 {
		t.Fatalf("upstream saw %d requests, want 2", calls)
	}
	if *rotations != 1 {
		t.Fatalf("rotations %d, want 1: a crowded node must be replaced", *rotations)
	}
}

// TestKiloProviderLimitRelaysTheRealReason pins the client-facing text: Kilo's
// wrapper message says only "Provider returned error", so the relay answers
// with the provider reason it hid in metadata.raw.
func TestKiloProviderLimitRelaysTheRealReason(t *testing.T) {
	fake := &fakeKilo{status: http.StatusTooManyRequests, body: `{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"scaledown/toolcall:free is temporarily rate-limited upstream. Please retry shortly, or add your own provider key to use your own limits: https://openrouter.ai/workspaces/default/byok","provider_name":"Particle AI","provider_error_code":"fleet_capacity_exhausted"}}}`}
	upstream := httptest.NewServer(http.HandlerFunc(fake.serve))
	defer upstream.Close()
	lane, _ := kiloRotationLane(t, upstream.URL, 1, func(*proxyTransport) bool { return true })
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "temporarily rate-limited upstream") {
		t.Fatalf("relayed body %q lost the provider reason", recorder.Body.String())
	}
	var document map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &document); err != nil {
		t.Fatalf("relayed body is not JSON: %v", err)
	}
	errorValue, _ := document["error"].(map[string]any)
	if message, _ := errorValue["message"].(string); strings.Contains(message, "openrouter.ai") || strings.Contains(message, "Provider returned error") {
		t.Fatalf("relayed message %q is not the actionable reason", message)
	}
}

// TestKiloProviderLimitRetriesAnotherExit pins the measured routing behaviour:
// upstream capacity is per address pool, so a provider-level 429 on one exit is
// retried through a different one instead of the same route.
func TestKiloProviderLimitRetriesAnotherExit(t *testing.T) {
	limited := &fakeKilo{status: http.StatusTooManyRequests, body: `{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"scaledown/toolcall:free is temporarily rate-limited upstream. Please retry shortly.","provider_name":"Particle AI","provider_error_code":"fleet_capacity_exhausted"}}}`}
	limitedUpstream := httptest.NewServer(http.HandlerFunc(limited.serve))
	defer limitedUpstream.Close()
	healthy := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	healthyUpstream := httptest.NewServer(http.HandlerFunc(healthy.serve))
	defer healthyUpstream.Close()
	limitedProxy, limitedHits := newCountingProxyTo(t, limitedUpstream.URL)
	healthyProxy, healthyHits := newCountingProxyTo(t, healthyUpstream.URL)
	lane := newPoolLane(t, healthyUpstream.URL, writeKiloPoolFile(t, limitedProxy.URL, healthyProxy.URL), 3)
	for i := 0; i < 2; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, body %s: the provider limit reached the client", i+1, recorder.Code, recorder.Body.String())
		}
	}
	if got := atomic.LoadInt32(limitedHits); got != 1 {
		t.Fatalf("the limited exit served %d requests, want 1", got)
	}
	if got := atomic.LoadInt32(healthyHits); got != 2 {
		t.Fatalf("the healthy exit served %d requests, want 2", got)
	}
}

// TestKiloServerErrorRetriesAnotherExit pins the 5xx path: a server error is
// not a verdict on the request, so the retry leaves through another exit
// instead of reaching the client.
func TestKiloServerErrorRetriesAnotherExit(t *testing.T) {
	broken := &fakeKilo{status: http.StatusServiceUnavailable, body: `{"error":{"message":"upstream unavailable"}}`}
	brokenUpstream := httptest.NewServer(http.HandlerFunc(broken.serve))
	defer brokenUpstream.Close()
	healthy := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	healthyUpstream := httptest.NewServer(http.HandlerFunc(healthy.serve))
	defer healthyUpstream.Close()
	brokenProxy, brokenHits := newCountingProxyTo(t, brokenUpstream.URL)
	healthyProxy, healthyHits := newCountingProxyTo(t, healthyUpstream.URL)
	lane := newPoolLane(t, healthyUpstream.URL, writeKiloPoolFile(t, brokenProxy.URL, healthyProxy.URL), 3)
	for i := 0; i < 2; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, body %s: a 5xx reached the client", i+1, recorder.Code, recorder.Body.String())
		}
	}
	if got := atomic.LoadInt32(brokenHits); got != 1 {
		t.Fatalf("the failing exit served %d requests, want 1", got)
	}
	if got := atomic.LoadInt32(healthyHits); got != 2 {
		t.Fatalf("the healthy exit served %d requests, want 2", got)
	}
}

// TestKiloQuarantinesAnExitAfterRepeatedFailures pins the quarantine: an exit
// that keeps failing at the transport level leaves the rotation instead of
// costing every later request its dial time.
func TestKiloQuarantinesAnExitAfterRepeatedFailures(t *testing.T) {
	now := time.Now()
	dead := &kiloExit{url: "http://127.0.0.1:1"}
	for i := 1; i <= maxExitFailures; i++ {
		if quarantined := dead.fail(now, time.Minute); quarantined != (i == maxExitFailures) {
			t.Fatalf("failure %d reported quarantine=%v", i, quarantined)
		}
	}
	if !dead.dead.Load() {
		t.Fatalf("the exit was not quarantined after %d failures", maxExitFailures)
	}
	alive := &kiloExit{url: "http://127.0.0.1:2"}
	lane := &kiloLane{
		cfg:      config.KiloConfig{ExitCooldownSeconds: 1, PoolRefreshSeconds: 3600},
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor: config.SecretRedactor(),
		exits:    []*kiloExit{dead, alive},
	}
	lane.loadedAt = time.Now()
	for i := 0; i < 4; i++ {
		if picked := lane.nextExit(now); picked != alive {
			t.Fatalf("pick %d returned %v, want the healthy exit", i+1, picked)
		}
	}
}

// TestKiloRevivesAQuarantinedExit pins recovery: once the exit answers a probe
// it returns to rotation, so a restarted tunnel needs no operator action.
func TestKiloRevivesAQuarantinedExit(t *testing.T) {
	answers := 0
	exit := &kiloExit{url: "http://127.0.0.1:3", client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		answers++
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"data":[]}`)), Header: http.Header{}}, nil
	})}}
	exit.fails.Store(maxExitFailures)
	exit.dead.Store(true)
	lane := &kiloLane{
		cfg:      config.KiloConfig{BaseURL: "http://127.0.0.1:9", ExitCooldownSeconds: 1},
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor: config.SecretRedactor(),
		exits:    []*kiloExit{exit},
	}
	lane.probeExit(exit)
	if answers != 1 {
		t.Fatalf("probe made %d requests, want 1", answers)
	}
	if exit.dead.Load() {
		t.Fatal("the recovered exit stayed quarantined")
	}
	if got := lane.nextExit(time.Now()); got != exit {
		t.Fatalf("nextExit returned %v, want the revived exit", got)
	}
}

// TestKiloLaneRotatesTheGatewayEgress pins the wiring: the lane asks the
// gateway's own pool controller to move the exit, so a Kilo 429 costs one
// rotation instead of a client-visible error.
func TestKiloLaneRotatesTheGatewayEgress(t *testing.T) {
	cfg := kiloTestConfig(t, `{"enabled": true, "base_url": "http://127.0.0.1:9"}`)
	gateway, err := New(cfg, nil, nil, nil)
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}
	if gateway.kilo == nil {
		t.Fatal("kilo lane is missing")
	}
	if gateway.kilo.rotateExit == nil {
		t.Fatal("kilo lane is not wired to the gateway's exit rotator")
	}
}

// TestKilo429IsModelLevel pins the classifier's conservative default: only
// error.type "upstream_error" is model-level; everything else - typed rate
// limits, untyped bodies, unparseable bodies - counts as a channel 429.
func TestKilo429IsModelLevel(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"model level", `{"error":{"code":null,"message":"Provider returned error","param":null,"type":"upstream_error"}}`, true},
		{"openrouter provider limit", `{"error":{"message":"Provider returned error","code":429,"metadata":{"raw":"scaledown/toolcall:free is temporarily rate-limited upstream. Please retry shortly.","provider_name":"Particle AI","is_byok":false}}}`, true},
		{"promotion limit typed", `{"error":{"code":"PROMOTION_MODEL_LIMIT_REACHED","message":"Sign up for free to continue and explore 500 other models. Takes 2 minutes, no credit card required. Or come back later.","type":"upstream_error"}}`, false},
		{"promotion limit null code", `{"error":{"code":null,"message":"Sign up for free to continue and explore 500 other models. Takes 2 minutes, no credit card required. Or come back later.","param":null,"type":"upstream_error"}}`, false},
		{"rate limit", `{"error":{"code":null,"message":"Rate limit exceeded","param":null,"type":"rate_limit_error"}}`, false},
		{"untyped", `{"error":{"message":"Rate limit exceeded for free models. Please try again later.","code":429}}`, false},
		{"not json", `upstream unavailable`, false},
		{"empty", ``, false},
	}
	for _, tc := range cases {
		if got := kilo429IsModelLevel([]byte(tc.body)); got != tc.want {
			t.Fatalf("%s: kilo429IsModelLevel(%q) = %v, want %v", tc.name, tc.body, got, tc.want)
		}
	}
}
func TestKiloRefreshModelsUpdatesDynamicList(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/models" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"kilo-auto/free","isFree":true},{"id":"scaledown/toolcall:free","isFree":true},{"id":"paid/model","isFree":false}]}`))
	}))
	defer upstream.Close()
	lane := &kiloLane{
		cfg:      config.KiloConfig{Enabled: true, BaseURL: upstream.URL + "/api/v1", ExposeModels: boolPtr(true)},
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor: config.SecretRedactor(),
	}
	count, err := lane.refreshModels(context.Background())
	if err != nil {
		t.Fatalf("refreshModels: %v", err)
	}
	if count != 2 {
		t.Fatalf("count %d, want 2", count)
	}
	ids := lane.exposedModelIDs()
	want := []string{"kilo/kilo-auto/free", "kilo/scaledown/toolcall:free"}
	if !slices.Equal(ids, want) {
		t.Fatalf("ids %v, want %v", ids, want)
	}
}

func TestKiloRefreshModelsFailureKeepsPreviousSnapshot(t *testing.T) {
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`upstream down`))
	}))
	defer bad.Close()
	lane := &kiloLane{
		cfg:      config.KiloConfig{Enabled: true, BaseURL: bad.URL, ExposeModels: boolPtr(true)},
		logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor: config.SecretRedactor(),
	}
	lane.setModels([]string{"kilo-auto/free"})
	before := lane.exposedModelIDs()
	if _, err := lane.refreshModels(context.Background()); err == nil {
		t.Fatal("expected refresh error")
	}
	after := lane.exposedModelIDs()
	if !slices.Equal(before, after) {
		t.Fatalf("snapshot changed on failure: before=%v after=%v", before, after)
	}
}

func boolPtr(v bool) *bool { return &v }

// TestKiloDaemonExitRefreshesItsEgress pins the daemon-exit path: a tunnel
// daemon owns the address behind it, so a 429 asks it to move to a fresh one
// and the same request is answered through it instead of resting the exit for
// its cooldown the way a pinned proxy has to.
func TestKiloDaemonExitRefreshesItsEgress(t *testing.T) {
	upstream := "http://kilo.invalid/api/v1"
	var served, refreshes int32
	var refreshed atomic.Bool
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/refresh-egress" {
			atomic.AddInt32(&refreshes, 1)
			refreshed.Store(true)
			_, _ = io.WriteString(w, `{"ok":true}`)
			return
		}
		atomic.AddInt32(&served, 1)
		if !refreshed.Load() {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, kiloRateLimitBody)
			return
		}
		_, _ = io.WriteString(w, kiloCompletion)
	}))
	defer daemon.Close()
	client, err := poolExitClient(daemon.URL)
	if err != nil {
		t.Fatal(err)
	}
	lane := &kiloLane{
		cfg:         config.KiloConfig{BaseURL: upstream, ExitCooldownSeconds: 60},
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		redactor:    config.SecretRedactor(),
		idleTimeout: 10 * time.Second,
		maxAttempts: 3,
		exits:       []*kiloExit{{url: daemon.URL, client: client}},
	}
	lane.discovered.Store([]string{daemon.URL})
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d, body %s: the refreshed daemon did not answer the retry", recorder.Code, recorder.Body.String())
	}
	if got := atomic.LoadInt32(&refreshes); got != 1 {
		t.Fatalf("the daemon was asked for a new egress %d times, want 1", got)
	}
	if got := atomic.LoadInt32(&served); got != 2 {
		t.Fatalf("the daemon served %d attempts, want 2 (rejected, then refreshed)", got)
	}
	if lane.exits[0].cooling(time.Now()) {
		t.Fatal("the refreshed daemon exit was rested instead of retried")
	}
}

// TestKiloAttemptsCoverTheWholePool pins the retry budget: a request must be
// able to walk every exit, or the ones the round-robin reaches last never get
// the chance to answer while the request fails with the first exits' 429.
func TestKiloAttemptsCoverTheWholePool(t *testing.T) {
	limited := &fakeKilo{status: http.StatusTooManyRequests, body: kiloRateLimitBody}
	limitedUpstream := httptest.NewServer(http.HandlerFunc(limited.serve))
	defer limitedUpstream.Close()
	healthy := &fakeKilo{status: http.StatusOK, body: kiloCompletion}
	healthyUpstream := httptest.NewServer(http.HandlerFunc(healthy.serve))
	defer healthyUpstream.Close()
	first, _ := newCountingProxyTo(t, limitedUpstream.URL)
	second, _ := newCountingProxyTo(t, limitedUpstream.URL)
	third, _ := newCountingProxyTo(t, healthyUpstream.URL)
	lane := newPoolLane(t, healthyUpstream.URL, writeKiloPoolFile(t, first.URL, second.URL, third.URL), 2)
	for i := 0; i < 3; i++ {
		recorder := kiloLaneCall(t, lane)
		if recorder.Code != http.StatusOK {
			t.Fatalf("request %d: status %d, body %s: the budget stopped before the paying exit", i+1, recorder.Code, recorder.Body.String())
		}
	}
}

// TestKiloReportsRepeatedLimitToController pins the pool-controller report: a
// pinned exit cannot give itself a new address, so once it has answered a run
// of 429s the lane tells the controller that owns it, which is what cools the
// exit and refills the slot with another node.
func TestKiloReportsRepeatedLimitToController(t *testing.T) {
	limited := &fakeKilo{status: http.StatusTooManyRequests, body: kiloRateLimitBody}
	limitedUpstream := httptest.NewServer(http.HandlerFunc(limited.serve))
	defer limitedUpstream.Close()
	reject, _ := newCountingProxyTo(t, limitedUpstream.URL)
	reported := make(chan string, 4)
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		select {
		case reported <- body["target"]:
		default:
		}
	}))
	defer controller.Close()
	lane := newPoolLane(t, limitedUpstream.URL, writeKiloPoolFile(t, reject.URL), 1)
	lane.cfg.ExitCooldownSeconds = 1
	lane.cfg.Report429URL = controller.URL
	// One rejection is a burst limit and is only counted; the second one inside
	// the reporting window is the run that is worth telling the controller.
	for i := 0; i < 2; i++ {
		if recorder := kiloLaneCall(t, lane); recorder.Code != http.StatusTooManyRequests {
			t.Fatalf("request %d: status %d, want the upstream 429 relayed", i+1, recorder.Code)
		}
		time.Sleep(1200 * time.Millisecond)
	}
	select {
	case target := <-reported:
		if target != reject.URL {
			t.Fatalf("reported %q, want the rejected exit %q", target, reject.URL)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the controller was never told which exit answered the limit")
	}
}

// TestKiloIdleWindowDoesNotTruncateALiveReply pins the 2026-12-05 change: an
// attempt is bounded by silence alone, so a stream that keeps producing output
// outlives the idle window and reaches the client whole.
func TestKiloIdleWindowDoesNotTruncateALiveReply(t *testing.T) {
	const chunks = 8
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for i := 0; i < chunks; i++ {
			time.Sleep(50 * time.Millisecond)
			fmt.Fprintf(w, "data: {\"id\":\"chatcmpl-kilo\",\"object\":\"chat.completion.chunk\",\"created\":1730000000,\"model\":\"kilo-auto/free\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"chunk-%d\"}}]}\n\n", i)
			if flusher != nil {
				flusher.Flush()
			}
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer upstream.Close()
	lane := &kiloLane{
		cfg:    config.KiloConfig{BaseURL: upstream.URL},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		transports: &proxyTransports{items: []*proxyTransport{{
			name:   "http://127.0.0.1:1",
			client: http.DefaultClient,
		}}},
		redactor:    config.SecretRedactor(),
		idleTimeout: 120 * time.Millisecond,
		maxAttempts: 1,
	}
	payload := map[string]any{
		"model":    "kilo/kilo-auto/free",
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": "ping"}},
	}
	recorder := httptest.NewRecorder()
	// The reply takes 400ms of wall clock, more than three idle windows: only a
	// per-attempt deadline would have cut it short.
	lane.handle(recorder, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), wire.Chat, payload, "kilo/kilo-auto/free")
	body := recorder.Body.String()
	for i := 0; i < chunks; i++ {
		if !strings.Contains(body, fmt.Sprintf("chunk-%d", i)) {
			t.Fatalf("stream stopped after %q: chunk %d never reached the client", body, i)
		}
	}
}

// TestKiloIdleWindowTimesOutASilentUpstream pins the other half: silence past
// the window is the only timeout the lane applies, and it is answered 504
// without walking the remaining exits.
func TestKiloIdleWindowTimesOutASilentUpstream(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(kiloCompletion))
	}))
	defer upstream.Close()
	defer close(release)
	lane := &kiloLane{
		cfg:    config.KiloConfig{BaseURL: upstream.URL},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		transports: &proxyTransports{items: []*proxyTransport{{
			name:   "http://127.0.0.1:1",
			client: http.DefaultClient,
		}}},
		redactor:    config.SecretRedactor(),
		idleTimeout: 80 * time.Millisecond,
		maxAttempts: 3,
	}
	recorder := kiloLaneCall(t, lane)
	if recorder.Code != http.StatusGatewayTimeout {
		t.Fatalf("status %d, want 504 for an upstream that never answered", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "upstream_timeout") {
		t.Fatalf("body %q does not name the idle timeout", recorder.Body.String())
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream saw %d attempts, want 1: a silent upstream is a verdict, not a route failure", got)
	}
}
