package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
)

func rollbackRecoverySnapshots(ctx context.Context, dest ZFSRunner, root string, base *snapshot, received map[string]uint64, l logger) error {
	if len(received) == 0 {
		return nil
	}

	// Limit the post-abort inventory to datasets we intend to roll back.
	affected := &snapshot{GUIDs: make(map[string]uint64)}
	byDataset := make(map[string][]string)
	for path := range received {
		suffix, name, ok := strings.Cut(path, "@")
		// zfs destroy interprets commas and percent signs as lists and ranges.
		if !ok || !datasetPartRE.MatchString(name) || strings.Contains(name, "%") || base.GUIDs[suffix] == 0 {
			return fmt.Errorf("invalid recovery snapshot %q", path)
		}
		affected.GUIDs[suffix] = base.GUIDs[suffix]
		byDataset[suffix] = append(byDataset[suffix], path)
	}
	current, err := recoverySnapshotRange(ctx, dest, root, base, affected, false)
	if err != nil {
		return err
	}
	if !maps.Equal(current, received) {
		return fmt.Errorf("destination snapshots changed during recovery on %s", root)
	}

	// Destroy individual verified snapshots. A plain rollback will refuse to
	// discard any new snapshot or bookmark created after the inventory.
	for _, suffix := range slices.Backward(slices.Sorted(maps.Keys(byDataset))) {
		slices.Sort(byDataset[suffix])
		for _, path := range byDataset[suffix] {
			guid, err := snapshotGUID(ctx, dest, root+path)
			if err != nil {
				return err
			}
			if guid != received[path] {
				return fmt.Errorf("snapshot changed during recovery on %s%s", root, path)
			}
			if err := dest.Run(ctx, "destroy", root+path); err != nil {
				return err
			}
		}
		path := root + suffix + "@" + base.Name
		l.warn("resume", "rolling back to %s", path)
		if err := dest.Run(ctx, "rollback", path); err != nil {
			return err
		}
	}
	return nil
}
