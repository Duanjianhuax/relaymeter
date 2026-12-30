// Package router resolves a client-facing model alias to an ordered list of
// upstream candidates: a single primary (chosen by smooth weighted
// round-robin) followed by failover standbys. It keeps per-alias SWRR cursor
// state so repeated picks distribute traffic in proportion to weight.
package router

import (
	"context"
	"errors"
	"sync"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// ErrUnknownModel is returned when an alias does not exist or is disabled.
var ErrUnknownModel = errors.New("unknown model")

// Candidate is one resolved upstream target.
type Candidate struct {
	Provider store.Provider
	Model    store.Model // carries the alias's prices
	Target   store.ModelTarget
}

// resolved is an internal (target + provider) pair.
type resolved struct {
	t store.ModelTarget
	p store.Provider
}

// Router resolves aliases using the store as its source of truth and keeps
// per-alias smooth-weighted-round-robin cursors.
type Router struct {
	store *store.Store

	mu   sync.Mutex
	swrr map[string]*swrr // alias -> cursor
}

// New builds a Router.
func New(s *store.Store) *Router {
	return &Router{store: s, swrr: map[string]*swrr{}}
}

// Resolve returns the primary candidate first, then failover options. Errors
// with ErrUnknownModel when the alias is missing/disabled or has no usable
// target (all providers missing/disabled).
//
// Ordering: primary is picked from weight>0 targets by smooth weighted
// round-robin; the rest of the weight>0 targets follow, then weight==0
// standbys. weight==0 means "no normal traffic, only taken over on failure".
func (r *Router) Resolve(ctx context.Context, alias string) ([]Candidate, error) {
	m, err := r.store.GetModel(ctx, alias)
	if errors.Is(err, store.ErrNotFound) || (err == nil && !m.Enabled) {
		return nil, ErrUnknownModel
	}
	if err != nil {
		return nil, err
	}
	targets, err := r.store.ListModelTargets(ctx, alias)
	if err != nil {
		return nil, err
	}

	var active, standby []resolved
	for _, t := range targets {
		if !t.Enabled {
			continue
		}
		p, err := r.store.GetProvider(ctx, t.ProviderID)
		if errors.Is(err, store.ErrNotFound) || (err == nil && !p.Enabled) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if t.Weight <= 0 {
			standby = append(standby, resolved{t, p})
		} else {
			active = append(active, resolved{t, p})
		}
	}
	if len(active) == 0 && len(standby) == 0 {
		return nil, ErrUnknownModel
	}

	out := make([]Candidate, 0, len(active)+len(standby))
	if len(active) > 0 {
		idx := r.pick(alias, active)
		out = append(out, toCandidate(active[idx], m))
		// Remaining active targets become failover options.
		for i, a := range active {
			if i == idx {
				continue
			}
			out = append(out, toCandidate(a, m))
		}
	}
	for _, s := range standby {
		out = append(out, toCandidate(s, m))
	}
	return out, nil
}

// Aliases lists enabled alias names for GET /v1/models.
func (r *Router) Aliases(ctx context.Context) ([]string, error) {
	models, err := r.store.ListModels(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(models))
	for _, m := range models {
		if m.Enabled {
			out = append(out, m.Alias)
		}
	}
	return out, nil
}

func toCandidate(rs resolved, m store.Model) Candidate {
	return Candidate{Provider: rs.p, Model: m, Target: rs.t}
}

// pick selects an index into active via smooth weighted round-robin over their
// weights, keeping per-alias cursor state so distribution is near-exact over
// many calls (far better than per-request random selection).
func (r *Router) pick(alias string, active []resolved) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.swrr[alias]
	if st == nil || len(st.current) != len(active) {
		st = &swrr{current: make([]int, len(active))}
		r.swrr[alias] = st
	}
	weights := make([]int, len(active))
	for i, a := range active {
		weights[i] = a.t.Weight
	}
	return st.next(weights)
}

// swrr is the classic Nginx smooth weighted round-robin state.
type swrr struct{ current []int }

func (s *swrr) next(weights []int) int {
	total, best, bestIdx := 0, -1<<63, 0
	for i, w := range weights {
		s.current[i] += w
		total += w
		if s.current[i] > best {
			best, bestIdx = s.current[i], i
		}
	}
	s.current[bestIdx] -= total
	return bestIdx
}
