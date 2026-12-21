package main

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"slices"
)

// A full retry never cleans up a destination tree. It can abort a proven
// unfinished first stream on an empty dataset, subject to the same checks
// as a new child in an incremental transfer.
func retryFullReceive(ctx context.Context, source, dest ZFSRunner, cfg Config, target *snapshot, resume resumeState, protection *recoveryHolds, l logger) error {
	if resume.Dest != cfg.Dest {
		return fmt.Errorf("cannot safely restart full replication after receiving part of %s", cfg.Dest)
	}
	inv, err := collectRecovery(ctx, source, dest, cfg, nil, target, resume, nil)
	if err != nil {
		return err
	}
	if err := authorizeAbort(inv); err != nil {
		return err
	}
	return applyRecovery(ctx, source, dest, inv, recoveryPlan{abort: resume, expected: inv.source.stream}, protection, l)
}

func restartFromHeldBase(ctx context.Context, source, dest ZFSRunner, cfg Config, base, target *snapshot, resume resumeState, restart *recursiveRestartError, protection *recoveryHolds, l logger) error {
	inv, err := collectRecovery(ctx, source, dest, cfg, base, target, resume, restart)
	if err != nil {
		return err
	}
	return replayIncremental(ctx, source, dest, inv, protection, l)
}

func prepareTokenlessReplay(ctx context.Context, source, dest ZFSRunner, cfg Config, base, target *snapshot, protection *recoveryHolds, l logger) error {
	inv, err := collectRecovery(ctx, source, dest, cfg, base, target, resumeState{}, nil)
	if err != nil {
		return err
	}
	inv.tokenlessStartup = true
	return replayIncremental(ctx, source, dest, inv, protection, l)
}

func replayIncremental(ctx context.Context, source, dest ZFSRunner, inv recoveryInventory, protection *recoveryHolds, l logger) error {
	plan, err := planRecovery(inv)
	if err != nil {
		return err
	}
	for suffix := range protection.preserve {
		if !plan.preserve[suffix] {
			return fmt.Errorf("previously preserved dataset changed during retry: %s%s", inv.cfg.Dest, suffix)
		}
	}
	if len(plan.exclude) != 0 {
		if err := checkReplay(ctx, source, inv.cfg, inv.base, inv.target.Name, plan.exclude); err != nil {
			return err
		}
	}
	return applyRecovery(ctx, source, dest, inv, plan, protection, l)
}

func applyRecovery(ctx context.Context, source, dest ZFSRunner, inv recoveryInventory, plan recoveryPlan, protection *recoveryHolds, l logger) error {
	cfg := inv.cfg
	for path := range plan.expired {
		exists, err := datasetExists(ctx, source, cfg.Source.Dataset+path)
		if err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("refusing to discard snapshot still on source: %s%s", cfg.Source.Dataset, path)
		}
	}
	if err := protection.pin(ctx, source, cfg.Source.Dataset, plan.expected, l); err != nil {
		return err
	}

	// Re-read both inventories after taking the holds. Source userrefs
	// are intentionally excluded: our own new pins have changed them.
	current, err := collectRecovery(ctx, source, dest, cfg, inv.base, inv.target, inv.resume, inv.restart)
	if err != nil {
		return err
	}
	current.tokenlessStartup = inv.tokenlessStartup
	if !reflect.DeepEqual(inv, current) {
		return fmt.Errorf("recovery inventory changed during validation on %s", cfg.Dest)
	}
	resume, err := destinationResume(ctx, dest, cfg.Dest, true)
	if err != nil {
		return err
	}
	if resume != plan.abort {
		return fmt.Errorf("saved receive changed during validation on %s", cfg.Dest)
	}
	for _, path := range slices.Sorted(maps.Keys(plan.expired)) {
		l.warn("resume", "will discard expired hourly snapshot %s before retry; its source copy has expired", cfg.Dest+path)
	}
	if plan.abort.Token != "" {
		l.warn("resume", "aborting partial receive on %s before retry", plan.abort.Dest)
		if err := dest.Run(ctx, "receive", "-A", plan.abort.Dest); err != nil {
			return err
		}
	}
	protection.exclude = plan.exclude
	protection.preserve = plan.preserve
	if len(plan.rollback) == 0 {
		return nil
	}
	base := &snapshot{Name: inv.base.Name, GUIDs: plan.bases}
	return rollbackRecoverySnapshots(ctx, dest, cfg.Dest, base, plan.rollback, l)
}
