package gateway

import (
	"context"

	"errors"

	"time"

	"opencode2api/internal/config"
	"opencode2api/internal/models"
	"opencode2api/internal/tetherpool"
)

// AvailabilitySnapshot returns the availability state of every free model in
// the current runtime's catalog.
func (m *RuntimeController) AvailabilitySnapshot() []models.Availability {
	items := []models.Availability{}
	r := m.current.Load()
	if r == nil {
		return items
	}
	for _, model := range r.gateway.catalog.List() {
		if r.gateway.catalog.IsFreeModel(model) {
			items = append(items, r.availability.Get(model))
		}
	}
	return items
}

// RestoreModel re-enables a free model by putting it under manual control
// (see AvailabilityRegistry.Restore), which also discards the results of
// probes already in flight. It fails for a model that is not a free model of
// the current catalog.
func (m *RuntimeController) RestoreModel(model string) error {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()
	r := m.current.Load()
	if r == nil {
		return errors.New("gateway runtime is unavailable")
	}
	for _, item := range m.AvailabilitySnapshot() {
		if item.Model == model {
			return r.availability.Restore(model, time.Now().UTC())
		}
	}
	return errors.New("unknown free model")
}

// SetManualModel switches a free model between manual and automatic control.
// Manual models stay enabled and are excluded from automatic probing.
func (m *RuntimeController) SetManualModel(model string, manual bool) error {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()
	r := m.current.Load()
	if r == nil {
		return errors.New("gateway runtime is unavailable")
	}
	for _, item := range m.AvailabilitySnapshot() {
		if item.Model == model {
			return r.availability.SetManual(model, manual, time.Now().UTC())
		}
	}
	return errors.New("unknown free model")
}

// IdentityResetResult reports what an operator Reset-identity call cleared.
type IdentityResetResult struct {
	Models          int `json:"models"`
	ZenKeys         int `json:"zen_keys"`
	GoKeys          int `json:"go_keys"`
	AnonymousExits  int `json:"anonymous_exits"`
	RotationGroups  int `json:"rotation_model_pauses"`
	RebindRequested int `json:"rebind_requested"`
}

// ResetIdentity is the operator's "new install" action, the server-side
// analogue of resetting a local OpenCode install to look like a first-run user.
// Here the derived state lives in the gateway, not a client: free-model
// availability disables, per-key quota/cooldown/probe state, anonymous exit
// cooldowns, the empirical anonymous-wall signal, and rotation pauses. Clearing
// them lets traffic re-admit the moment the upstream daily window reopens
// (00:00 UTC) instead of waiting out our own timers. It also asks TetherPool to
// refresh each key's exit (the "new egress IP" half of the community reset).
//
// It cannot create quota — the free tier's daily allowance is upstream's — only
// stop the gateway's own bookkeeping from outliving the wall. Credential
// quarantines are left intact: a dead key's 401/403 is not a quota window, and
// clearing it would only re-hammer the upstream with a rejected credential.
func (m *RuntimeController) ResetIdentity() (IdentityResetResult, error) {
	m.updateMu.Lock()
	defer m.updateMu.Unlock()
	r := m.current.Load()
	if r == nil {
		return IdentityResetResult{}, errors.New("gateway runtime is unavailable")
	}
	g := r.gateway
	var res IdentityResetResult
	modelsCleared, err := r.availability.ResetAll(time.Now().UTC())
	if err != nil {
		return res, err
	}
	res.Models = modelsCleared
	res.ZenKeys = g.zenNodes.ClearCooldowns()
	res.GoKeys = g.goNodes.ClearCooldowns()
	res.AnonymousExits = g.anonymous.ClearCooldowns()
	g.anonWallCount.Store(0)
	g.anonWallLastAt.Store(0)
	res.RotationGroups = g.rotation.ClearPauses()
	if g.tpRebind != nil && g.cfg.TetherPool.Enabled {
		for _, pool := range []*upstreamNodes{g.zenNodes, g.goNodes} {
			for _, node := range pool.nodes {
				select {
				case g.tpRebind <- tetherpool.RebindRequest{AccountID: tetherpool.AccountID(node.key), KeyID: config.KeyDisplayID(node.key), Reason: "reset_identity"}:
					res.RebindRequested++
				default:
				}
			}
		}
	}
	m.logger.Info("identity reset applied", "component", "gateway", "event", "identity_reset",
		"models", res.Models, "zen_keys", res.ZenKeys, "go_keys", res.GoKeys,
		"anonymous_exits", res.AnonymousExits, "rotation_model_pauses", res.RotationGroups, "rebind_requested", res.RebindRequested)
	return res, nil
}

// startAvailabilityChecks probes due free models at once and then every
// minute until Shutdown or the root context stops it. It runs on the
// controller's root context, so it survives runtime swaps.
func (m *RuntimeController) startAvailabilityChecks() {
	ctx, cancel := context.WithCancel(m.root)
	m.availabilityCancel = cancel
	m.availabilitySweep = make(chan struct{}, 1)
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			m.checkFreeModels(ctx)
			select {
			case <-ctx.Done():
				return
			case <-m.availabilitySweep:
			case <-ticker.C:
			}
		}
	}()
}

// RequestAvailabilitySweep marks every automatic free model due for a probe
// and wakes the probe loop, so the availability page's refresh re-probes
// instead of waiting out the minute ticker. A request while a sweep is
// already queued is a no-op: the queued sweep reads the freshly marked
// records as it iterates.
func (m *RuntimeController) RequestAvailabilitySweep() {
	r := m.current.Load()
	if r == nil {
		return
	}
	if err := r.availability.ScheduleSweep(); err != nil {
		m.logger.Warn("model availability sweep could not be scheduled", "error", err)
	}
	select {
	case m.availabilitySweep <- struct{}{}:
	default:
	}
}

// checkFreeModels probes, one at a time, every free model under automatic
// control whose next check is due. A result is recorded only while the
// runtime that ran the probe is still current.
func (m *RuntimeController) checkFreeModels(ctx context.Context) {
	for _, item := range m.AvailabilitySnapshot() {
		if ctx.Err() != nil {
			return
		}
		r := m.current.Load()
		if r == nil {
			return
		}
		// A WARP probe is a real OpenCode request: an automatic sweep must not
		// take the last exit and rotate it away on a 429. Wait until the pool
		// has a spare, and stop the sweep entirely once one probe has retired
		// an exit, so a burst of probes cannot drain the warm bench.
		var warpCooling int
		if r.gateway.warp != nil {
			snapshot := r.gateway.warp.Snapshot()
			if snapshot.Active <= 1 {
				return
			}
			warpCooling = snapshot.Cooling
		}
		item = r.availability.Get(item.Model)
		if item.Manual {
			continue
		}
		if time.Now().Before(item.NextCheck) {
			continue
		}
		result := r.gateway.probeFreeModel(ctx, item.Model)
		if !result.attempted || ctx.Err() != nil {
			continue
		}
		// Config changes may replace credentials or endpoints during a probe.
		m.updateMu.Lock()
		if m.current.Load() == r {
			if err := r.availability.Record(item.Model, item.Generation, result.success, result.reason, result.channel, time.Now().UTC(), result.effort); err != nil {
				m.logger.Warn("model availability state save failed", "error", err)
			}
			m.logger.Info("free model availability checked", "component", "models", "event", "availability_checked", "model", item.Model, "available", result.success, "reason", result.reason, "channel", result.channel)
		}
		m.updateMu.Unlock()
		if r.gateway.warp != nil && r.gateway.warp.Snapshot().Cooling > warpCooling {
			// The probe's 429 retired an exit. Leave the rest of the sweep for
			// the next tick instead of spending the remaining warm exits.
			return
		}
	}
}
