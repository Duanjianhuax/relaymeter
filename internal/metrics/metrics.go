// Package metrics is a tiny hand-written Prometheus exposition layer: five
// series exposed as text/plain; version=0.0.4. It deliberately avoids
// client_golang to keep the module dependency-free (single binary, two deps).
//
// Labels never include key_id or tenant — those would create high-cardinality,
// tenant-shaped series and leak customer structure. Provider is "unknown" when
// no upstream was contacted.
package metrics

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// histogram buckets (seconds), fixed so M4 and dashboards are stable.
var bucketBounds = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

type reqKey struct{ provider, alias, status string }
type tokKey struct{ provider, typ string }
type costKey struct{ provider, alias string }

// Registry holds all counters/gauges/histograms behind one mutex. Label
// combinations are bounded (dozens of providers × aliases), so a coarse lock is
// the right call: reads snapshot under the same lock.
type Registry struct {
	mu sync.Mutex

	requests map[reqKey]float64
	tokens   map[tokKey]float64
	cost     map[costKey]float64
	replays  float64

	latency map[string]*histogram // provider -> histogram
}

type histogram struct {
	counts []uint64 // per bucket (cumulative computed at render)
	sum    float64
	total  uint64
}

// New builds an empty registry.
func New() *Registry {
	return &Registry{
		requests: map[reqKey]float64{},
		tokens:   map[tokKey]float64{},
		cost:     map[costKey]float64{},
		latency:  map[string]*histogram{},
	}
}

func unknownIfEmpty(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

// IncRequest counts one request outcome. status must be one of the four
// requests.status values (ok/failed/incomplete/error).
func (r *Registry) IncRequest(provider, alias, status string) {
	if r == nil {
		return
	}
	provider = unknownIfEmpty(provider)
	r.mu.Lock()
	r.requests[reqKey{provider, alias, status}]++
	r.mu.Unlock()
}

// AddTokens adds prompt or completion tokens for a provider.
func (r *Registry) AddTokens(provider, typ string, n int) {
	if r == nil || n <= 0 {
		return
	}
	provider = unknownIfEmpty(provider)
	r.mu.Lock()
	r.tokens[tokKey{provider, typ}] += float64(n)
	r.mu.Unlock()
}

// AddCost adds metered USD cost for a provider/alias.
func (r *Registry) AddCost(provider, alias string, usd float64) {
	if r == nil || usd <= 0 {
		return
	}
	provider = unknownIfEmpty(provider)
	r.mu.Lock()
	r.cost[costKey{provider, alias}] += usd
	r.mu.Unlock()
}

// ObserveLatency records one upstream call duration for a provider.
func (r *Registry) ObserveLatency(provider string, seconds float64) {
	if r == nil {
		return
	}
	provider = unknownIfEmpty(provider)
	r.mu.Lock()
	h := r.latency[provider]
	if h == nil {
		h = &histogram{counts: make([]uint64, len(bucketBounds))}
		r.latency[provider] = h
	}
	for i, b := range bucketBounds {
		if seconds <= b {
			h.counts[i]++
		}
	}
	h.sum += seconds
	h.total++
	r.mu.Unlock()
}

// IncReplay counts an idempotent replay (no labels).
func (r *Registry) IncReplay() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.replays++
	r.mu.Unlock()
}

// Render produces the Prometheus text exposition. Output is deterministic:
// series are sorted so repeated scrapes diff cleanly.
func (r *Registry) Render() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	var b strings.Builder

	b.WriteString("# HELP relaymeter_requests_total Requests by provider, alias and status.\n")
	b.WriteString("# TYPE relaymeter_requests_total counter\n")
	for _, k := range sortedReqKeys(r.requests) {
		fmt.Fprintf(&b, "relaymeter_requests_total{provider=%q,alias=%q,status=%q} %s\n",
			k.provider, k.alias, k.status, fmtNum(r.requests[k]))
	}

	b.WriteString("# HELP relaymeter_tokens_total Tokens by provider and type (prompt|completion).\n")
	b.WriteString("# TYPE relaymeter_tokens_total counter\n")
	for _, k := range sortedTokKeys(r.tokens) {
		fmt.Fprintf(&b, "relaymeter_tokens_total{provider=%q,type=%q} %s\n",
			k.provider, k.typ, fmtNum(r.tokens[k]))
	}

	b.WriteString("# HELP relaymeter_cost_usd_total Metered cost in USD by provider and alias.\n")
	b.WriteString("# TYPE relaymeter_cost_usd_total counter\n")
	for _, k := range sortedCostKeys(r.cost) {
		fmt.Fprintf(&b, "relaymeter_cost_usd_total{provider=%q,alias=%q} %s\n",
			k.provider, k.alias, strconv.FormatFloat(r.cost[k], 'g', -1, 64))
	}

	b.WriteString("# HELP relaymeter_upstream_latency_seconds Upstream call latency in seconds.\n")
	b.WriteString("# TYPE relaymeter_upstream_latency_seconds histogram\n")
	for _, prov := range sortedHistoKeys(r.latency) {
		h := r.latency[prov]
		var cum uint64
		for i, bound := range bucketBounds {
			cum = h.counts[i]
			fmt.Fprintf(&b, "relaymeter_upstream_latency_seconds_bucket{provider=%q,le=%q} %d\n",
				prov, strconv.FormatFloat(bound, 'g', -1, 64), cum)
		}
		fmt.Fprintf(&b, "relaymeter_upstream_latency_seconds_bucket{provider=%q,le=\"+Inf\"} %d\n", prov, h.total)
		fmt.Fprintf(&b, "relaymeter_upstream_latency_seconds_sum{provider=%q} %s\n",
			prov, strconv.FormatFloat(h.sum, 'g', -1, 64))
		fmt.Fprintf(&b, "relaymeter_upstream_latency_seconds_count{provider=%q} %d\n", prov, h.total)
	}

	b.WriteString("# HELP relaymeter_idempotent_replays_total Idempotent replays served (no upstream call).\n")
	b.WriteString("# TYPE relaymeter_idempotent_replays_total counter\n")
	fmt.Fprintf(&b, "relaymeter_idempotent_replays_total %s\n", fmtNum(r.replays))

	return b.String()
}

// fmtNum formats an integer-valued float without a decimal point.
func fmtNum(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

func sortedReqKeys(m map[reqKey]float64) []reqKey {
	ks := make([]reqKey, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool {
		a, c := ks[i], ks[j]
		if a.provider != c.provider {
			return a.provider < c.provider
		}
		if a.alias != c.alias {
			return a.alias < c.alias
		}
		return a.status < c.status
	})
	return ks
}

func sortedTokKeys(m map[tokKey]float64) []tokKey {
	ks := make([]tokKey, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool {
		a, c := ks[i], ks[j]
		if a.provider != c.provider {
			return a.provider < c.provider
		}
		return a.typ < c.typ
	})
	return ks
}

func sortedCostKeys(m map[costKey]float64) []costKey {
	ks := make([]costKey, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Slice(ks, func(i, j int) bool {
		a, c := ks[i], ks[j]
		if a.provider != c.provider {
			return a.provider < c.provider
		}
		return a.alias < c.alias
	})
	return ks
}

func sortedHistoKeys(m map[string]*histogram) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
