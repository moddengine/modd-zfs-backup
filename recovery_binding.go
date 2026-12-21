package main

import (
	"context"
	"errors"
	"slices"
	"strings"
)

// Newly created recursive snapshots initially have only the root GUID.
func ensureTargetGUIDs(ctx context.Context, source ZFSRunner, root string, target *snapshot) error {
	if len(target.GUIDs) != 0 {
		return nil
	}
	guids, err := snapshotGUIDs(ctx, source, root, target.Name)
	if err != nil {
		return err
	}
	if guids[root] != target.GUID {
		return errors.New("source snapshot changed before retry")
	}
	target.GUIDs = make(map[string]uint64, len(guids))
	for path, guid := range guids {
		target.GUIDs[strings.TrimPrefix(path, root)] = guid
	}
	return nil
}

type hourlyReceive struct {
	toName           string
	fromGUID, toGUID uint64
}

// A manual receive can share a predecessor with our send but target a
// snapshot after our backup. Require the exact consecutive pair inside -I.
func (r hourlyReceive) inTransfer(snaps []snapshot, dataset, suffix string, base, target *snapshot) bool {
	start := slices.IndexFunc(snaps, func(s snapshot) bool {
		return s.Name == base.Name && s.GUID == base.GUIDs[suffix]
	})
	end := slices.IndexFunc(snaps, func(s snapshot) bool {
		return s.Name == target.Name && s.GUID == target.GUIDs[suffix]
	})
	to := slices.IndexFunc(snaps, func(s snapshot) bool {
		return s.GUID == r.toGUID && dataset+"@"+s.Name == r.toName
	})
	return start >= 0 && start < to && to < end && snaps[to-1].GUID == r.fromGUID
}
