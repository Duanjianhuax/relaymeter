// Package bootstrap seeds providers/models/keys from an optional YAML file so
// a fresh instance can serve traffic before the admin UI exists. Seeding is
// idempotent: providers/models upsert, keys are only inserted when the store
// has none.
package bootstrap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/config"
	"github.com/Duanjianhuax/relaymeter/internal/cryptoutil"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// Apply writes the bootstrap data into s. The sealer encrypts provider keys.
func Apply(ctx context.Context, s *store.Store, sealer *cryptoutil.Sealer, b config.Bootstrap, log *slog.Logger) error {
	now := time.Now()
	for _, p := range b.Providers {
		sealed, err := sealer.Seal([]byte(p.APIKey))
		if err != nil {
			return fmt.Errorf("seal provider %q: %w", p.ID, err)
		}
		enabled := true
		if p.Enabled != nil {
			enabled = *p.Enabled
		}
		w := p.Weight
		if w <= 0 {
			w = 1
		}
		if err := s.UpsertProvider(ctx, store.Provider{
			ID: p.ID, Name: p.Name, Type: p.Type, BaseURL: p.BaseURL,
			APIKeyEnc: sealed, Weight: w, Enabled: enabled, CreatedAt: now,
		}); err != nil {
			return fmt.Errorf("upsert provider %q: %w", p.ID, err)
		}
	}
	for _, m := range b.Models {
		enabled := true
		if m.Enabled != nil {
			enabled = *m.Enabled
		}
		if err := s.UpsertModel(ctx, store.Model{
			Alias: m.Alias, InputPrice: m.InputPrice, OutputPrice: m.OutputPrice, Enabled: enabled,
		}); err != nil {
			return fmt.Errorf("upsert model %q: %w", m.Alias, err)
		}
	}
	for _, t := range b.Targets {
		enabled := true
		if t.Enabled != nil {
			enabled = *t.Enabled
		}
		if err := s.UpsertModelTarget(ctx, store.ModelTarget{
			Alias: t.Alias, ProviderID: t.ProviderID, UpstreamModel: t.UpstreamModel,
			Weight: t.Weight, Enabled: enabled,
		}); err != nil {
			return fmt.Errorf("upsert target %q->%q: %w", t.Alias, t.ProviderID, err)
		}
	}

	// Keys: only seed when the store is empty to avoid duplicating on restart.
	n, err := s.CountKeys(ctx)
	if err != nil {
		return err
	}
	if n == 0 {
		for i, k := range b.Keys {
			sum := sha256.Sum256([]byte(k.Key))
			if err := s.UpsertKey(ctx, store.APIKey{
				ID:      fmt.Sprintf("bootkey%d", i+1),
				KeyHash: hex.EncodeToString(sum[:]),
				Name:    k.Name, Tenant: k.Tenant,
				RPMLimit: k.RPMLimit, DailyBudgetUSD: k.DailyBudgetUSD,
				Enabled: true, CreatedAt: now,
			}); err != nil {
				return fmt.Errorf("upsert key %q: %w", k.Name, err)
			}
		}
		if len(b.Keys) > 0 {
			log.Info("seeded api keys from bootstrap", "count", len(b.Keys))
		}
	}
	return nil
}
