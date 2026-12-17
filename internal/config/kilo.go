package config

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// KiloConfig configures the optional Kilo AI gateway channel, a second
// upstream that serves models whose ID carries the kilo/ prefix. The channel
// is manual-select only; the operator decision behind it is to install the
// channel without any automatic demotion onto it:
//
//   - Fallback is parsed and persisted but never consumed: no zen 429 ever
//     reroutes a request onto Kilo, whatever the field says.
//   - ModelMap is parsed and persisted but never consumed: a model is never
//     silently renamed onto a Kilo model.
//   - BudgetPerHour is parsed and persisted but never consumed: the channel
//     holds no local quota. The only limit that matters is Kilo's own hourly
//     window per egress IP, and the lane answers it by rotating the exit and
//     resending, never by turning a client away.
//
// APIKey empty means anonymous access, which Kilo grants to its free models
// at 200 requests per hour per egress IP.
type KiloConfig struct {
	Enabled       bool              `json:"enabled"`
	BaseURL       string            `json:"base_url"`
	APIKey        string            `json:"api_key,omitempty"`
	BudgetPerHour int               `json:"budget_per_hour,omitempty"`
	Fallback      bool              `json:"fallback,omitempty"`
	ModelMap      map[string]string `json:"model_map,omitempty"`
	// ExposeModels lists the Kilo free models under the kilo/ prefix in
	// /v1/models. Nil means true.
	ExposeModels *bool `json:"expose_models,omitempty"`
	// PoolFile names a urpool pool.json (or any document of that shape). Every
	// healthy proxy in it becomes one egress the lane may leave through, so a
	// burst is spread over the pool's exits instead of funnelling through the
	// single active exit a pool gateway exposes. Kilo grants its free quota per
	// egress IP, so each exit is a separate allowance. Empty keeps the lane on
	// the gateway's configured proxies.
	PoolFile string `json:"pool_file,omitempty"`
	// PoolRefreshSeconds is how long one read of PoolFile is reused. Default 15.
	PoolRefreshSeconds int `json:"pool_refresh_seconds,omitempty"`
	// ExitCooldownSeconds is how long a pool exit that answered 429, or failed
	// at the transport level, is skipped. Default 60.
	ExitCooldownSeconds int `json:"exit_cooldown_seconds,omitempty"`
	// PoolEndpoints are extra proxy URLs (for example standalone tunnel
	// daemons) that join the same balanced pool as the pool file's exits. Every
	// egress the deployment owns carries its share; none of them is a standby.
	PoolEndpoints []string `json:"pool_endpoints,omitempty"`
	// PoolCooledStatus keeps a pool exit that urpool is resting only because
	// Zen rate-limited its address. Kilo counts its own quota per address, so
	// such an exit still serves this channel: dropping it would waste an
	// address one service exhausted and the other never touched.
	PoolCooledStatus bool `json:"pool_cooled_status,omitempty"`
	// PoolPortRange, when set, is a localhost TCP port range such as
	// "18090-18099" that the lane scans for tunnel daemons: every port whose
	// /health answers joins the balanced pool, so a daemon started later needs
	// no configuration change and no restart.
	PoolPortRange string `json:"pool_port_range,omitempty"`
	// Report429URL is the pool controller endpoint that hears which exit
	// answered a rate limit (urpool's /report-429). A pool exit is one pinned
	// address, so switching inside the pool cannot give it a new one: only the
	// controller can cool that exit and refill its slot with another node.
	Report429URL string `json:"report_429_url,omitempty"`
}

// Normalize fills the defaults and validates the fields. Fallback and ModelMap
// pass through untouched: they are reserved for a future explicit opt-in.
func (k *KiloConfig) Normalize() error {
	if k == nil {
		return nil
	}
	k.BaseURL = strings.TrimSpace(k.BaseURL)
	if k.BaseURL == "" {
		k.BaseURL = "https://ai-gateway.kilo.ai/api/v1"
	}
	parsed, err := url.Parse(k.BaseURL)
	if err != nil || parsed.Host == "" || (strings.ToLower(parsed.Scheme) != "http" && strings.ToLower(parsed.Scheme) != "https") {
		return errors.New("kilo.base_url must be an http or https URL")
	}
	k.APIKey = strings.TrimSpace(k.APIKey)
	if k.BudgetPerHour == 0 {
		k.BudgetPerHour = 180
	}
	if k.BudgetPerHour < 1 || k.BudgetPerHour > 1000 {
		return errors.New("kilo.budget_per_hour must be between 1 and 1000")
	}
	for from, to := range k.ModelMap {
		if strings.TrimSpace(from) == "" || strings.TrimSpace(to) == "" {
			return fmt.Errorf("kilo.model_map contains an empty mapping %q: %q", from, to)
		}
	}
	if k.ExposeModels == nil {
		expose := true
		k.ExposeModels = &expose
	}
	k.PoolFile = strings.TrimSpace(k.PoolFile)
	if k.PoolRefreshSeconds == 0 {
		k.PoolRefreshSeconds = 15
	}
	if k.PoolRefreshSeconds < 1 || k.PoolRefreshSeconds > 3600 {
		return errors.New("kilo.pool_refresh_seconds must be between 1 and 3600")
	}
	if k.ExitCooldownSeconds == 0 {
		k.ExitCooldownSeconds = 60
	}
	if k.ExitCooldownSeconds < 1 || k.ExitCooldownSeconds > 86400 {
		return errors.New("kilo.exit_cooldown_seconds must be between 1 and 86400")
	}
	endpoints := make([]string, 0, len(k.PoolEndpoints))
	for _, raw := range k.PoolEndpoints {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		parsed, err := url.Parse(raw)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return fmt.Errorf("kilo.pool_endpoints entry %q must be an http or https proxy URL", raw)
		}
		endpoints = append(endpoints, raw)
	}
	k.PoolEndpoints = endpoints
	k.PoolPortRange = strings.TrimSpace(k.PoolPortRange)
	if k.Report429URL = strings.TrimSpace(k.Report429URL); k.Report429URL != "" {
		parsed, err := url.Parse(k.Report429URL)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			return errors.New("kilo.report_429_url must be an http or https URL")
		}
	}
	if _, _, ok := k.PortRange(); k.PoolPortRange != "" && !ok {
		return fmt.Errorf("kilo.pool_port_range %q must be a port or a start-end range", k.PoolPortRange)
	}
	return nil
}

// PortRange returns the configured local port range, or ok=false when none is
// set or the value is unreadable.
func (k *KiloConfig) PortRange() (start, end int, ok bool) {
	if k == nil {
		return 0, 0, false
	}
	raw := strings.TrimSpace(k.PoolPortRange)
	if raw == "" {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(raw, "%d-%d", &start, &end); err != nil {
		start, end = 0, 0
		if _, single := fmt.Sscanf(raw, "%d", &start); single != nil {
			return 0, 0, false
		}
		end = start
	}
	if start < 1 || end > 65535 || start > end || end-start > 63 {
		return 0, 0, false
	}
	return start, end, true
}

// Exposing reports whether the Kilo free models belong in /v1/models.
func (k *KiloConfig) Exposing() bool {
	return k != nil && k.ExposeModels != nil && *k.ExposeModels
}

// Clone returns a deep copy, so a live or saved configuration never shares
// its maps and pointers with another holder.
func (k *KiloConfig) Clone() *KiloConfig {
	if k == nil {
		return nil
	}
	copied := *k
	if k.ModelMap != nil {
		modelMap := make(map[string]string, len(k.ModelMap))
		for from, to := range k.ModelMap {
			modelMap[from] = to
		}
		copied.ModelMap = modelMap
	}
	if k.ExposeModels != nil {
		expose := *k.ExposeModels
		copied.ExposeModels = &expose
	}
	if k.PoolEndpoints != nil {
		copied.PoolEndpoints = append([]string(nil), k.PoolEndpoints...)
	}
	return &copied
}
