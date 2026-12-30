// Package router resolves a client-facing model alias to an ordered list of
// upstream candidates. M1 returns a single candidate; weighted selection and
// cross-provider failover are layered on in M2 without changing this API.
package router

import (
	"context"
	"errors"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// ErrUnknownModel is returned when an alias does not exist or is disabled.
var ErrUnknownModel = errors.New("unknown model")

// Candidate is one resolved upstream target.
type Candidate struct {
	Provider store.Provider
	Model    store.Model
}

// Router resolves aliases using the store as its source of truth.
type Router struct {
	store *store.Store
}

// New builds a Router.
func New(s *store.Store) *Router { return &Router{store: s} }

// Resolve returns candidate upstreams for alias, primary first. It errors with
// ErrUnknownModel when the alias is missing or disabled, and skips candidates
// whose provider is disabled.
func (r *Router) Resolve(ctx context.Context, alias string) ([]Candidate, error) {
	m, err := r.store.GetModel(ctx, alias)
	if errors.Is(err, store.ErrNotFound) || (err == nil && !m.Enabled) {
		return nil, ErrUnknownModel
	}
	if err != nil {
		return nil, err
	}
	p, err := r.store.GetProvider(ctx, m.ProviderID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, ErrUnknownModel
	}
	if err != nil {
		return nil, err
	}
	cands := make([]Candidate, 0, 1)
	if p.Enabled {
		cands = append(cands, Candidate{Provider: p, Model: m})
	}
	if len(cands) == 0 {
		return nil, ErrUnknownModel
	}
	return cands, nil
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
