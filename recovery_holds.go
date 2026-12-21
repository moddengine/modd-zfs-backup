package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Keep each SSH command comfortably below the shell's argument length limit.
const recoveryHoldBatchSize = 128

// Keep source copies protected across all retries, until the receiver has
// the same GUIDs and both sides hold the completed backup.
type recoveryHolds struct {
	preserve  map[string]bool // datasets prior attempts already proved complete
	exclude   []string        // completed new subtrees, passed to zfs send -X
	snapshots map[string]uint64
	releases  []func()
}

func (h *recoveryHolds) pin(ctx context.Context, source ZFSRunner, root string, expected map[string]uint64, l logger) error {
	if h.snapshots != nil {
		if !maps.Equal(h.snapshots, expected) {
			return fmt.Errorf("recovery stream changed during retry on %s", root)
		}
		return h.verify(ctx, source, root)
	}
	needed := maps.Clone(expected)
	release, err := pinRecoverySnapshots(ctx, source, root, needed, l)
	if err != nil {
		return err
	}
	h.snapshots = needed
	h.releases = append(h.releases, release)
	return nil
}

func (h *recoveryHolds) verify(ctx context.Context, dest ZFSRunner, root string) error {
	paths := make([]string, 0, len(h.snapshots))
	for path := range h.snapshots {
		paths = append(paths, root+path)
	}
	slices.Sort(paths)
	for batch := range slices.Chunk(paths, recoveryHoldBatchSize) {
		if err := verifyRecoveryGUIDs(ctx, dest, root, h.snapshots, batch); err != nil {
			return fmt.Errorf("verify restored snapshots: %w", err)
		}
	}
	return nil
}

func (h *recoveryHolds) release() {
	for _, release := range h.releases {
		release()
	}
	h.releases = nil
}

// pinRecoverySnapshots protects source copies while their destination copies
// are rolled back and resent. The caller releases them after verification.
func pinRecoverySnapshots(ctx context.Context, source ZFSRunner, root string, snapshots map[string]uint64, l logger) (func(), error) {
	paths := make([]string, 0, len(snapshots))
	for suffix, guid := range snapshots {
		dataset, name, ok := strings.Cut(suffix, "@")
		if !ok || (dataset != "" && !strings.HasPrefix(dataset, "/")) || validateDataset(root+dataset) != nil ||
			!datasetPartRE.MatchString(name) || len(root+suffix) > 255 || guid == 0 {
			return nil, fmt.Errorf("invalid recovery snapshot %q", root+suffix)
		}
		paths = append(paths, root+suffix)
	}
	slices.Sort(paths)

	tag := "mzb-recovery-" + rand.Text()
	attempted := 0
	release := func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		releaseRecoveryHolds(cleanup, source, tag, paths[:attempted], l)
	}
	for batch := range slices.Chunk(paths, recoveryHoldBatchSize) {
		// A lost SSH response can hide a successful or partial hold.
		attempted += len(batch)
		if err := source.Run(ctx, append([]string{"hold", tag}, batch...)...); err != nil {
			release()
			return nil, fmt.Errorf("hold recovery snapshots: %w", err)
		}
	}
	for batch := range slices.Chunk(paths, recoveryHoldBatchSize) {
		if err := verifyRecoveryGUIDs(ctx, source, root, snapshots, batch); err != nil {
			release()
			return nil, err
		}
	}
	return release, nil
}

func releaseRecoveryHolds(ctx context.Context, source ZFSRunner, tag string, paths []string, l logger) {
	for batch := range slices.Chunk(paths, recoveryHoldBatchSize) {
		if err := source.Run(ctx, append([]string{"release", tag}, batch...)...); err == nil {
			continue
		}
		// A partially successful hold may leave some paths without the
		// tag, preventing the whole batch from being released at once.
		for _, path := range batch {
			if ctx.Err() != nil {
				l.warn("resume", "timed out releasing recovery holds with tag %s", tag)
				return
			}
			held, err := hasHold(ctx, source, path, tag)
			if err != nil {
				l.warn("resume", "unable to confirm release of %s on %s: %v", tag, path, err)
				continue
			}
			if held {
				if err := source.Run(ctx, "release", tag, path); err != nil {
					l.warn("resume", "unable to release %s on %s: %v", tag, path, err)
				}
			}
		}
	}
}

func verifyRecoveryGUIDs(ctx context.Context, runner ZFSRunner, root string, snapshots map[string]uint64, batch []string) error {
	out, err := runner.Output(ctx, append([]string{"get", "-H", "-p", "-o", "name,value", "guid"}, batch...)...)
	if err != nil {
		return fmt.Errorf("verify recovery snapshots: %w", err)
	}
	found := make(map[string]uint64, len(batch))
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return fmt.Errorf("invalid recovery GUID listing %q", line)
		}
		guid, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil || guid == 0 || found[fields[0]] != 0 || !slices.Contains(batch, fields[0]) {
			return fmt.Errorf("invalid recovery GUID listing %q", line)
		}
		found[fields[0]] = guid
	}
	for _, path := range batch {
		if found[path] != snapshots[strings.TrimPrefix(path, root)] {
			return fmt.Errorf("missing or changed recovery snapshot: %s", path)
		}
	}
	return nil
}
